package wacall

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	mc "github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const (
	// An offer we can answer may come just after the announcement of the call.
	unanswerableDelay = 5 * time.Second
	aloneTimeout      = time.Minute
	maxSeenGroupCalls = 64

	ackPartial      = 207 // Some of the people could not be rung.
	ackGroupHasCall = 427
)

// groupSetup is the group half of a client, guarded by client.mu.
type groupSetup struct {
	callmedia.GroupHandlers
	seen map[string]bool // call IDs offered or announced to us
}

// groupState is the group half of a call, guarded by client.mu.
type groupState struct {
	jid types.JID
	raw *mc.Call
	// joining: WhatsApp may have heard from us about this call. Until then it
	// must not hear anything, so that ignoring a call is not declining it.
	joining bool
	roster  []callmedia.GroupParticipant
	alone   *time.Timer
}

// groupCall is what the glue sees of a call in a group.
type groupCall struct{ *call }

var (
	_ callmedia.GroupCalls        = (*client)(nil)
	_ callmedia.IncomingGroupCall = groupCall{}
	_ callmedia.OutgoingCall      = groupCall{}
	_ callmedia.GroupLeg          = groupCall{}
)

func (l *client) OnGroup(h callmedia.GroupHandlers) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		l.groups.GroupHandlers = h
	}
}

func isGroup(j types.JID) bool { return j.User != "" && j.Server == types.GroupServer }

// see records a call ID and reports whether it is new.
func (g *groupSetup) see(id string) bool {
	if g.seen[id] {
		return false
	}
	if g.seen == nil || len(g.seen) >= maxSeenGroupCalls {
		g.seen = make(map[string]bool)
	}
	g.seen[id] = true
	return true
}

func (l *client) PlaceGroup(ctx context.Context, groupJID string, members []string) (out callmedia.OutgoingCall, err error) {
	group, err := types.ParseJID(groupJID)
	if err != nil || !isGroup(group) {
		return nil, errors.New("wacall: expected a group JID")
	}
	targets := make([]types.JID, len(members))
	for i, member := range members {
		if targets[i], err = types.ParseJID(member); err != nil || !directJID(targets[i]) {
			return nil, errors.New("wacall: expected user JIDs")
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	c, err := l.reserveGroup(false, group)
	if err != nil {
		return nil, err
	}
	defer c.recoverSetup(&err)
	setup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	defer context.AfterFunc(c.ctx, cancel)()
	if err = c.direct.PlaceGroup(setup, group, targets); err != nil {
		l.log.Debug().Err(err).Msg("WhatsApp group offer failed")
		_ = c.end(context.Background(), "offer_failed", false)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("wacall: could not send group offer")
	}
	c.group.raw.OnGroupState(c.onRoster)
	if ctx.Err() != nil {
		_ = c.Cancel(context.Background())
		return nil, ctx.Err()
	}
	return groupCall{c}, nil
}

func (l *client) reserveGroup(incoming bool, group types.JID) (*call, error) {
	return l.reserveCall(incoming, false, &groupState{jid: group, joining: !incoming})
}

// handleGroup takes the events that differ for group calls and reports whether
// it did. Everything else goes through the same path as 1:1 calls.
func (l *client) handleGroup(evt any, c *call, bound bool) bool {
	ours := func(id string) bool { return bound && c.group != nil && c.ID() == id }
	switch ev := evt.(type) {
	case *events.CallOffer:
		if ev == nil || ev.Data == nil {
			return false
		}
		info, invited := ev.Data.GetOptionalChildByTag("group_info")
		group := ev.GroupJID
		if group.IsEmpty() && invited {
			group = info.AttrGetter().OptionalJIDOrEmpty("group-jid")
		}
		if group.IsEmpty() && !invited {
			return false
		}
		attrs := ev.Data.AttrGetter()
		if attrs.OptionalString("is_call_ended") == "1" || attrs.OptionalString("terminate_reason") != "" {
			if ours(ev.CallID) {
				c.direct.Handle(ev)
			}
		} else if invited {
			l.ringGroup(ev, group)
		}
		return true
	case *events.CallOfferNotice:
		if ev != nil {
			l.noticeGroup(ev)
		}
		return true
	case *events.CallAccept:
		// One member answering doesn't make them the call's address.
		if ev == nil || !ours(ev.CallID) {
			return false
		}
		c.direct.Handle(ev)
		return true
	case *events.UnknownCallEvent:
		if bound && c.group == nil {
			return false // 1:1 video controls
		}
		if ev == nil || ev.Node == nil {
			return true
		}
		envelope, err := signaling.ParseCallControlEnvelope(ev.Node)
		if err != nil || !ours(envelope.CallID) || (envelope.Action.Tag != "group_update" && envelope.Action.Tag != "enc_rekey") {
			return true
		}
		// Official clients name the action in this ack. whatsmeow follows up
		// with its own ack, without the name, once we return.
		if ack, ok := signaling.BuildCallControlAck(ev.Node, envelope.Action.Tag); ok {
			ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
			_ = l.send(ctx, ack)
			cancel()
		}
		c.direct.Handle(ev)
		return true
	}
	return false
}

func fresh(at time.Time) bool { return at.IsZero() || time.Since(at) < 30*time.Second }

// ringGroup rings for an invitation, if this group is wanted and the login is
// free. In every other case WhatsApp hears nothing from us.
func (l *client) ringGroup(ev *events.CallOffer, group types.JID) {
	l.mu.Lock()
	wanted, ring := l.groups.Wanted, l.groups.Ring
	l.mu.Unlock()
	if wanted == nil || ring == nil || ev.CallID == "" || !isGroup(group) || !directJID(ev.CallCreator) || !fresh(ev.Timestamp) || !wanted(group.String()) {
		return
	}
	l.mu.Lock()
	l.groups.see(ev.CallID)
	l.mu.Unlock()
	c, err := l.reserveGroup(true, group)
	if err != nil {
		return
	}
	var failed error
	defer c.recoverSetup(&failed)
	l.mu.Lock()
	if c.reason != "" {
		l.mu.Unlock()
		return
	}
	c.video = signaling.OfferHasVideo(ev.Data)
	l.mu.Unlock()
	if err = c.direct.OfferGroup(ev); err != nil {
		l.log.Debug().Err(err).Msg("WhatsApp group offer unusable")
		_ = c.end(context.Background(), "offer_unavailable", false)
		return
	}
	l.mu.Lock()
	c.answer = func(ctx context.Context) error { return c.direct.AnswerGroup(ctx, c.ID(), c.video) }
	l.mu.Unlock()
	c.group.raw.OnGroupState(c.onRoster)
	if c.ctx.Err() == nil {
		ring(groupCall{c})
	}
}

// noticeGroup handles a call that WhatsApp only announced. If no invitation
// follows, there is no way for a linked device to join it.
func (l *client) noticeGroup(ev *events.CallOfferNotice) {
	l.mu.Lock()
	h := l.groups.GroupHandlers
	l.mu.Unlock()
	if h.Wanted == nil || h.Unanswerable == nil || ev.CallID == "" || !isGroup(ev.GroupJID) || !fresh(ev.Timestamp) || !h.Wanted(ev.GroupJID.String()) {
		return
	}
	key := "notice:" + ev.CallID
	l.mu.Lock()
	first := !l.closed && !l.groups.seen[ev.CallID] && l.groups.see(key)
	l.mu.Unlock()
	if !first {
		return
	}
	time.AfterFunc(unanswerableDelay, func() {
		l.mu.Lock()
		skip := l.closed || l.groups.seen[ev.CallID]
		l.mu.Unlock()
		if !skip {
			h.Unanswerable(ev.CallID, ev.GroupJID.String())
		}
	})
}

// onRoster keeps the participant list, and leaves a call everyone else has left.
func (c *call) onRoster(state mc.GroupCallState) {
	store := c.login.wa.Store
	own, ownPN := store.GetLID().ToNonAD(), store.GetJID().ToNonAD()
	var roster []callmedia.GroupParticipant
	others := 0
	for _, p := range state.Participants {
		jid := p.JID.ToNonAD()
		if jid == own || jid == ownPN {
			continue
		}
		who := callmedia.GroupParticipant{ID: jid.String(), Connected: p.State == "connected"}
		if !p.PN.IsEmpty() {
			who.PhoneJID = p.PN.ToNonAD().String()
		}
		if who.Connected {
			others++
		}
		roster = append(roster, who)
	}
	c.login.mu.Lock()
	defer c.login.mu.Unlock()
	g := c.group
	g.roster = roster
	if others > 0 && g.alone != nil {
		g.alone.Stop()
		g.alone = nil
	} else if others == 0 && c.accepted && c.reason == "" && g.alone == nil {
		var timer *time.Timer
		timer = time.AfterFunc(aloneTimeout, func() {
			c.login.mu.Lock()
			still := g.alone == timer
			c.login.mu.Unlock()
			if still {
				_ = c.end(context.Background(), "alone", true)
			}
		})
		g.alone = timer
	}
}

func (g groupCall) GroupJID() string { return g.group.jid.String() }

func (g groupCall) Participants() []callmedia.GroupParticipant {
	g.login.mu.Lock()
	defer g.login.mu.Unlock()
	return append([]callmedia.GroupParticipant(nil), g.group.roster...)
}

func (g groupCall) JoinRecoveryData() []byte { return g.routeData() }

func (g groupCall) Answer(ctx context.Context) (callmedia.Leg, error) {
	if ctx.Err() != nil {
		_ = g.Reject(context.Background())
		return nil, ctx.Err()
	}
	g.login.mu.Lock()
	if g.reason == "" {
		g.group.joining = true
	}
	g.login.mu.Unlock()
	if _, err := g.call.Answer(ctx); err != nil {
		return nil, err
	}
	return g, nil // The same leg, with its group methods.
}

func (g groupCall) WaitAnswered(ctx context.Context) (callmedia.Leg, error) {
	if _, err := g.call.WaitAnswered(ctx); err != nil {
		if g.ackCode.Load() == ackGroupHasCall {
			return nil, callmedia.ErrGroupHasCall
		}
		return nil, err
	}
	return g, nil
}

// ringingRecovery is stored for a group call that only rang here. There is
// nothing to leave, so a crash needs no cleanup.
type ringingRecovery struct{ Ringing bool }

func (c *call) routeData() []byte {
	data, _ := json.Marshal(c.route)
	return data
}

func (c *call) onlyRang() bool { return c.group != nil && !c.group.joining }

func onlyRangData(data []byte) bool {
	var r ringingRecovery
	return json.Unmarshal(data, &r) == nil && r.Ringing
}

// routable accepts a user, or the call service's address for that same call.
func routable(r mc.Route) bool { return directJID(r.To) || r.To == mc.GroupServiceJID(r.ID) }
