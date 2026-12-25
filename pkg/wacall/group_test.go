//lint:file-ignore SA1019 Call signalling is only reachable through DangerousInternals.

package wacall

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	mc "github.com/purpshell/meowcaller"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

var (
	testGroup = types.NewJID("120363000000000001", types.GroupServer)
	ownLID    = types.JID{User: "100", Server: types.HiddenUserServer, Device: 5}
	creator   = types.JID{User: "200", Server: types.HiddenUserServer, Device: 1}
	third     = types.JID{User: "300", Server: types.HiddenUserServer}
)

type groupLogin struct {
	*client
	mu     sync.Mutex
	sent   []waBinary.Node
	calls  []callmedia.IncomingGroupCall
	missed []string
	code   string // answers every stanza that wants an ack
}

func newGroupLogin(t *testing.T) *groupLogin {
	g := &groupLogin{client: login(t)}
	g.wa.Store.LID = ownLID
	g.client.send = func(ctx context.Context, n waBinary.Node) error {
		g.mu.Lock()
		g.sent = append(g.sent, n)
		code := g.code
		g.mu.Unlock()
		if n.Tag == "call" {
			g.wa.DangerousInternals().ReceiveResponse(ctx, ack(n.Attrs["id"].(string), code))
		}
		return nil
	}
	g.OnGroup(callmedia.GroupHandlers{
		Wanted:       func(group string) bool { return group == testGroup.String() },
		Ring:         func(c callmedia.IncomingGroupCall) { g.calls = append(g.calls, c) },
		Unanswerable: func(id, _ string) { g.mu.Lock(); g.missed = append(g.missed, id); g.mu.Unlock() },
	})
	return g
}

func (g *groupLogin) dispatch(evt any) { g.wa.DangerousInternals().DispatchEvent(evt) }

func (g *groupLogin) tags() (tags []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, n := range g.sent {
		if n.Tag == "ack" {
			tags = append(tags, "ack:"+n.Attrs["type"].(string))
		} else {
			tags = append(tags, n.GetChildren()[0].Tag)
		}
	}
	g.sent = nil
	return
}

// lastTo is where the latest stanza went.
func (g *groupLogin) lastTo() any {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sent[len(g.sent)-1].Attrs["to"]
}

func groupInfo(tx string, connected ...types.JID) waBinary.Node {
	users := make([]waBinary.Node, 0, 3)
	for i, jid := range []types.JID{ownLID, creator, third} {
		state := "invited"
		dev := waBinary.Node{Tag: "device", Attrs: waBinary.Attrs{"jid": jid}}
		if slices.Contains(connected, jid) {
			state = "connected"
			dev.Attrs["pid"] = string(rune('0' + i))
		}
		users = append(users, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid.ToNonAD(), "state": state}, Content: []waBinary.Node{dev}})
	}
	return waBinary.Node{Tag: "group_info", Attrs: waBinary.Attrs{"media": "audio", "transaction-id": tx, "connected-limit": "32"}, Content: users}
}

func groupOffer(id string, group types.JID) *events.CallOffer {
	return &events.CallOffer{
		BasicCallMeta: types.BasicCallMeta{CallID: id, From: creator, CallCreator: creator, GroupJID: group, Timestamp: time.Now()},
		Data: &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"call-id": id, "call-creator": creator},
			Content: []waBinary.Node{groupInfo("1", creator)}},
	}
}

func groupUpdate(id, tx string, connected ...types.JID) *events.UnknownCallEvent {
	return &events.UnknownCallEvent{Node: &waBinary.Node{Tag: "call",
		Attrs: waBinary.Attrs{"id": "s" + tx, "from": mc.GroupServiceJID(id), "t": "1"},
		Content: []waBinary.Node{{Tag: "group_update", Attrs: waBinary.Attrs{"call-id": id, "call-creator": creator},
			Content: []waBinary.Node{groupInfo(tx, connected...)}}}}}
}

func TestGroupOfferOnlyRingsWhereWanted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGroupLogin(t)
		defer g.Close()
		old := groupOffer("OLD", testGroup)
		old.Timestamp = time.Now().Add(-time.Minute)
		g.dispatch(groupOffer("OTHER", types.NewJID("1", types.GroupServer)))
		g.dispatch(groupOffer("ADHOC", types.EmptyJID))
		g.dispatch(old)
		g.OnGroup(callmedia.GroupHandlers{})
		g.dispatch(groupOffer("OFF", testGroup))
		time.Sleep(2 * time.Minute)
		if len(g.calls) != 0 || g.active != nil || g.tags() != nil {
			t.Fatal("rang or replied for an unwanted group call")
		}
	})
}

// Whatever ends the ringing here, WhatsApp must not hear of it: that would
// decline the call on the user's phone too.
func TestIgnoredGroupCallSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for name, ignore := range map[string]func(*groupLogin, callmedia.IncomingGroupCall){
			"rejected":  func(_ *groupLogin, c callmedia.IncomingGroupCall) { _ = c.Reject(t.Context()) },
			"no_answer": func(*groupLogin, callmedia.IncomingGroupCall) { time.Sleep(2 * time.Minute) },
			"closed":    func(g *groupLogin, _ callmedia.IncomingGroupCall) { g.Close() },
			"disconnected": func(g *groupLogin, _ callmedia.IncomingGroupCall) {
				g.dispatch(&events.Disconnected{})
				time.Sleep(reconnectGrace + time.Second) // the socket stays down
				g.dispatch(&events.Connected{})
			},
			"rejected2": func(_ *groupLogin, c callmedia.IncomingGroupCall) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				_, _ = c.Answer(ctx)
			},
		} {
			g := newGroupLogin(t)
			g.dispatch(groupOffer("CALL", testGroup))
			if len(g.calls) != 1 || g.calls[0].GroupJID() != testGroup.String() || g.calls[0].PeerJID() != creator.ToNonAD().String() {
				t.Fatal(name, "did not ring")
			}
			c := g.calls[0]
			data := c.RecoveryData()
			ignore(g, c)
			synctest.Wait()
			if <-c.Ended(); name != "rejected2" && c.EndReason() != name {
				t.Error(name, c.EndReason())
			}
			if name != "closed" {
				if err := g.EndStale(t.Context(), data); err != nil {
					t.Error(name, err)
				}
			}
			if tags := g.tags(); tags != nil {
				t.Errorf("%s sent %v", name, tags)
			}
			g.Close()
		}
	})
}

func TestGroupCallAnswerAndLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGroupLogin(t)
		defer g.Close()
		g.dispatch(groupOffer("CALL", testGroup))
		c := g.calls[0]
		g.active.direct.Stats.Allocated.Store(true)
		g.active.direct.Stats.RelayIn.Add(1)

		// The login has one slot. Neither kind of call may disturb this one.
		g.dispatch(groupOffer("SECOND", testGroup))
		if _, err := g.Place(t.Context(), "300@lid"); err == nil || len(g.calls) != 1 || g.tags() != nil {
			t.Fatal("second call got in")
		}

		leg, err := c.Answer(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if tags := g.tags(); !slices.Equal(tags, []string{"preaccept", "accept"}) {
			t.Fatal(tags)
		}
		people := func() (connected int) {
			for _, p := range leg.(callmedia.GroupLeg).Participants() {
				if p.ID == ownLID.ToNonAD().String() {
					t.Error("listed ourselves")
				}
				if p.Connected {
					connected++
				}
			}
			return
		}
		g.dispatch(groupUpdate("CALL", "2", ownLID, creator, third))
		if people() != 2 || !slices.Equal(g.tags(), []string{"ack:group_update"}) {
			t.Fatal("roster not applied or not acknowledged")
		}
		g.dispatch(&events.CallTerminate{BasicCallMeta: types.BasicCallMeta{CallID: "CALL", From: third}})
		g.dispatch(&events.CallAccept{BasicCallMeta: types.BasicCallMeta{CallID: "CALL", From: third}})
		g.dispatch(groupUpdate("OTHER", "9", ownLID))
		g.dispatch(groupUpdate("CALL", "3", ownLID))
		time.Sleep(aloneTimeout / 2)
		g.dispatch(groupUpdate("CALL", "4", ownLID, third)) // Back in time.
		time.Sleep(2 * aloneTimeout)
		if people() != 1 || g.active == nil {
			t.Fatal("left although someone is there")
		}
		g.tags()
		g.dispatch(groupUpdate("CALL", "5", ownLID))
		time.Sleep(aloneTimeout + time.Second)
		<-leg.Done()
		if leg.EndReason() != "alone" || g.lastTo() != mc.GroupServiceJID("CALL") || !slices.Equal(g.tags(), []string{"ack:group_update", "terminate"}) {
			t.Fatal("did not leave the empty call", leg.EndReason())
		}
	})
}

func bindGroup(t *testing.T, g *groupLogin) (*call, groupCall) {
	t.Helper()
	c, err := g.reserveGroup(false, testGroup)
	if err != nil {
		t.Fatal(err)
	}
	if !c.attach(&mc.Call{}, mc.Route{ID: "CALL", To: mc.GroupServiceJID("CALL"), Creator: ownLID}) {
		t.Fatal("attach failed")
	}
	return c, groupCall{c}
}

func TestOutgoingGroupCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGroupLogin(t)
		defer g.Close()
		if _, err := g.PlaceGroup(t.Context(), "300@lid", nil); err == nil {
			t.Fatal("placed a group call to a person")
		}
		if _, err := g.PlaceGroup(t.Context(), testGroup.String(), []string{"1@g.us"}); err == nil {
			t.Fatal("rang a group as a person")
		}
		offer := func(id string) waBinary.Node {
			return waBinary.Node{Tag: "call", Attrs: waBinary.Attrs{"id": id}, Content: []waBinary.Node{{Tag: "offer"}}}
		}
		// Not everyone could be rung. The call stands.
		c, out := bindGroup(t, g)
		g.code = "207"
		if err := c.send(t.Context(), offer("a")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if c.EndReason() != "" {
			t.Fatal("partial success ended the call", c.EndReason())
		}
		data := out.RecoveryData()
		g.tags()
		if err := out.Cancel(t.Context()); err != nil || !slices.Equal(g.tags(), []string{"terminate"}) {
			t.Fatal("cancel did not leave", err)
		}
		g.code = ""
		if err := g.EndStale(t.Context(), data); err != nil || g.lastTo() != mc.GroupServiceJID("CALL") {
			t.Fatal("crash recovery", err)
		}
		if g.EndStale(t.Context(), []byte(`{"ID":"CALL","To":"OTHER@call","Creator":"200@lid"}`)) == nil {
			t.Fatal("accepted another call's address")
		}

		c, out = bindGroup(t, g)
		g.code = "427"
		_ = c.send(t.Context(), offer("b"))
		if _, err := out.WaitAnswered(t.Context()); !errors.Is(err, callmedia.ErrGroupHasCall) {
			t.Fatal(err)
		}
		// 1:1 offers keep treating 207 as a refusal.
		one := bind(t, g.client, false)
		g.code = "207"
		_ = one.send(t.Context(), offer("c"))
		<-one.done
		if one.EndReason() != "server_error" {
			t.Fatal(one.EndReason())
		}
	})
}

func TestAnnouncedGroupCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGroupLogin(t)
		defer g.Close()
		notice := func(id string, group types.JID) {
			for range 2 {
				g.dispatch(&events.CallOfferNotice{BasicCallMeta: types.BasicCallMeta{CallID: id, From: creator, CallCreator: creator, GroupJID: group, Timestamp: time.Now()}, Type: "group"})
			}
		}
		notice("NOTICE", testGroup)
		notice("OTHER", types.NewJID("1", types.GroupServer))
		notice("BOTH", testGroup)
		time.Sleep(time.Second)
		g.dispatch(groupOffer("BOTH", testGroup))
		time.Sleep(time.Minute)
		synctest.Wait()
		if !slices.Equal(g.missed, []string{"NOTICE"}) || len(g.calls) != 1 || g.tags() != nil {
			t.Fatal(g.missed, len(g.calls))
		}
	})
}
