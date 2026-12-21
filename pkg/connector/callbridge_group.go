package connector

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// Group calls: an add-on to the call bridge behind call_bridge.group_calls and
// a separate opt-in per login and group. See CALLS.md.

type CallBridgeGroupConfig struct {
	Enabled      bool `yaml:"enabled"`
	ConfirmAbove int  `yaml:"confirm_above"`
}

// groupRun is the group half of a callBridgeRun, nil when group calls are off.
type groupRun struct {
	calls  callmedia.GroupCalls
	mu     sync.Mutex
	wanted map[types.JID]bool
	leg    callmedia.GroupLeg
	group  types.JID
}

func groupJID(peer string) (types.JID, bool) {
	jid, err := types.ParseJID(peer)
	return jid, err == nil && jid.User != "" && jid.Server == types.GroupServer
}

func (g *groupRun) wants(group types.JID) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.wanted[group]
}

func (g *groupRun) want(group types.JID, on bool) {
	if g != nil {
		g.mu.Lock()
		g.wanted[group] = on
		g.mu.Unlock()
	}
}

// during records the connected call for status replies. Call the result after it.
func (g *groupRun) during(peer string, leg callmedia.Leg) func() {
	group, isGroup := groupJID(peer)
	groupLeg, ok := leg.(callmedia.GroupLeg)
	if g == nil || !isGroup || !ok {
		return func() {}
	}
	set := func(leg callmedia.GroupLeg, group types.JID) {
		g.mu.Lock()
		g.leg, g.group = leg, group
		g.mu.Unlock()
	}
	set(groupLeg, group)
	return func() { set(nil, types.EmptyJID) }
}

func (g *groupRun) participants(group types.JID) ([]callmedia.GroupParticipant, bool) {
	if g == nil {
		return nil, false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.leg == nil || g.group != group {
		return nil, false
	}
	return g.leg.Participants(), true
}

// attachGroups turns group calls on for a run. Without it the WhatsApp side
// leaves them alone and auto-reply behaves as before.
func (wa *WhatsAppClient) attachGroups(ctx context.Context, run *callBridgeRun) {
	calls, ok := run.wa.(callmedia.GroupCalls)
	store := wa.Main.callGroups
	if !run.cfg.GroupCalls.Enabled || !ok || store == nil {
		return
	}
	wanted, err := store.wanted(ctx, run.login)
	if err != nil {
		run.log.Warn().Msg("Could not load group call settings, leaving group calls alone")
		return
	}
	g := &groupRun{calls: calls, wanted: wanted}
	run.groups = g
	calls.OnGroup(callmedia.GroupHandlers{
		Wanted: func(group string) bool {
			jid, ok := groupJID(group)
			return ok && g.wants(jid)
		},
		Ring: func(offer callmedia.IncomingGroupCall) {
			if callReplies.markCall(time.Now(), string(run.login), offer.ID()) {
				run.start(offer.GroupJID(), offer)
			}
		},
		Unanswerable: func(callID, group string) {
			run.notice(callID, group, "A call started. WhatsApp only announced it here, so it can be joined on your phone but not from Matrix.")
		},
	})
}

// ringingGroup reports whether group calls in this group ring in Matrix. The
// auto-reply declines a call for the whole account, so it must stay out.
func (wa *WhatsAppClient) ringingGroup(group types.JID) bool {
	r := wa.calls.active.Load()
	return r != nil && !group.IsEmpty() && r.groups.wants(group)
}

// place dials the contact, or the members chosen when the command was given.
func (c *bridgedCall) place(ctx context.Context) (callmedia.OutgoingCall, error) {
	if c.members == nil {
		return c.run.wa.Place(ctx, c.peer)
	}
	if c.run.groups == nil {
		return nil, errors.New("group calls are off")
	}
	return c.run.groups.calls.PlaceGroup(ctx, c.peer, c.members)
}

// joining swaps in the recovery data for a call we are about to be part of.
// While it only rings there is nothing for a restarted bridge to leave.
func (c *bridgedCall) joining(ctx context.Context) bool {
	offer, ok := c.offer.(callmedia.IncomingGroupCall)
	if !ok {
		return true
	}
	if err := c.run.store.retrack(ctx, c.id, offer.JoinRecoveryData()); err != nil {
		c.log.Error().Msg("Could not persist group call recovery data")
		return false
	}
	return true
}

// summary adapts the closing notice for group calls.
func (c *bridgedCall) summary(body string, err error) string {
	if _, ok := groupJID(c.peer); !ok || !c.started.IsZero() {
		return body
	}
	switch {
	case errors.Is(err, callmedia.ErrGroupHasCall):
		return "This group is already in a call. Join it on your phone."
	case c.offer == nil:
		return "Group call did not connect. Nobody joined, or it was cancelled."
	case isEnded(c.offer.Ended()):
		return body
	case err != nil:
		return "Could not join the group call. It was not declined for the others."
	default:
		return "Group call not answered here. It was not declined for the others."
	}
}

func (wa *WhatsAppClient) groupName(ctx context.Context, group types.JID) string {
	if portal, _ := wa.Main.Bridge.GetExistingPortalByKey(ctx, wa.makeWAPortalKey(group)); portal != nil && portal.Name != "" {
		return portal.Name
	}
	return "WhatsApp group"
}

// openGroupRoom makes the private room for a group call. The mixed audio comes
// from the bridge bot, as it would be wrong to show it as one member speaking.
func (wa *WhatsAppClient) openGroupRoom(ctx context.Context, group types.JID, dp bridgev2.MatrixAPI) (callmedia.RingRequest, error) {
	bot := wa.Main.Bridge.Bot
	if bot.GetMXID() == dp.GetMXID() {
		return callmedia.RingRequest{}, errors.New("call rooms need separate bot and user accounts")
	}
	return wa.createBridgeRoom(ctx, "WhatsApp group call: "+wa.groupName(ctx, group), bot, dp)
}

// groupNotice goes to the management room. Other Matrix users can be in the
// group's portal, and these notices are about one person's login.
func (wa *WhatsAppClient) groupNotice(group types.JID, body string) {
	br := wa.Main.Bridge
	ctx, cancel := context.WithTimeout(br.BackgroundCtx, cleanupTimeout)
	defer cancel()
	room, err := wa.UserLogin.User.GetManagementRoom(ctx)
	if err == nil {
		err = sendGroupNotice(ctx, br.Bot, room, wa.groupName(ctx, group)+": "+body)
	}
	if err != nil {
		br.Log.Warn().Msg("Failed to send group call notice")
	}
}

func sendGroupNotice(ctx context.Context, bot bridgev2.MatrixAPI, room id.RoomID, body string) error {
	_, err := bot.SendMessage(ctx, room, event.EventMessage, &event.Content{
		Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: body},
	}, nil)
	return err
}

// callGroupUpgrades has its own version table so it can be dropped or changed
// without touching the 1:1 tables. It is only created when the switch is on.
var callGroupUpgrades = dbutil.BuildUpgradeTable().
	WithRaw(0, 1, 0, "Add homestacks group call opt-in", dbutil.TxnModeOn, func(ctx context.Context, db *dbutil.Database) error {
		_, err := db.Exec(ctx, `CREATE TABLE homestacks_call_group (
			bridge_id TEXT NOT NULL, login_id TEXT NOT NULL, group_jid TEXT NOT NULL,
			PRIMARY KEY (bridge_id, login_id, group_jid),
			FOREIGN KEY (bridge_id, login_id) REFERENCES user_login (bridge_id, id) ON DELETE CASCADE
		)`)
		return err
	}).Finish()

type callGroupStore struct {
	db     *dbutil.Database
	bridge networkid.BridgeID
}

func (wc *WhatsAppConnector) startGroupCalls(ctx context.Context) error {
	if !wc.Config.CallBridge.Enabled || !wc.Config.CallBridge.GroupCalls.Enabled {
		return nil
	}
	db := wc.Bridge.DB.Child("homestacks_call_group_version", callGroupUpgrades, dbutil.ZeroLogger(wc.Bridge.Log))
	if err := db.Upgrade(ctx); err != nil {
		return fmt.Errorf("group calls: %w", err)
	}
	wc.callGroups = &callGroupStore{db, wc.Bridge.ID}
	return nil
}

func (s *callGroupStore) wanted(ctx context.Context, login networkid.UserLoginID) (map[types.JID]bool, error) {
	rows, err := s.db.Query(ctx, `SELECT group_jid FROM homestacks_call_group WHERE bridge_id=$1 AND login_id=$2`, s.bridge, login)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := make(map[types.JID]bool)
	for rows.Next() {
		var raw string
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if jid, ok := groupJID(raw); ok {
			groups[jid] = true
		}
	}
	return groups, rows.Err()
}

func (s *callGroupStore) set(ctx context.Context, login networkid.UserLoginID, group types.JID, on bool) error {
	q := `DELETE FROM homestacks_call_group WHERE bridge_id=$1 AND login_id=$2 AND group_jid=$3`
	if on {
		q = `INSERT INTO homestacks_call_group (bridge_id, login_id, group_jid) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`
	}
	_, err := s.db.Exec(ctx, q, s.bridge, login, group.String())
	return err
}

func (s *callBridgeStore) retrack(ctx context.Context, key string, data []byte) error {
	res, err := s.db.Exec(ctx, `UPDATE homestacks_call_bridge_wa SET recovery=$3 WHERE bridge_id=$1 AND call_id=$2`, s.bridge, key, data)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return errors.New("call is not tracked")
	}
	return nil
}

func logGroupStart(log *zerolog.Logger, people int) {
	log.Info().Int("people", people).Msg("Starting a group call on request")
}
