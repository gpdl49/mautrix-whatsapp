package connector

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

type callRoomIntent interface{ Matrix() *appservice.IntentAPI }

func bridgeRoomRequest(name string) *mautrix.ReqCreateRoom {
	// Leave users unset. v11 keeps the preset's creator grant and v12
	// gives the creator implicit privileges and forbids a creator entry.
	levels := &event.PowerLevelsEventContent{Events: map[string]int{}, InvitePtr: ptr.Ptr(100)}
	for _, typ := range callRoomMemberEvents {
		levels.Events[typ] = 0
	}
	return &mautrix.ReqCreateRoom{
		Name: name, Visibility: "private", Preset: "private_chat",
		CreationContent:    map[string]any{"m.federate": false},
		PowerLevelOverride: levels,
		InitialState: []*event.Event{{
			Type: event.StateHistoryVisibility, StateKey: ptr.Ptr(""),
			Content: event.Content{Parsed: &event.HistoryVisibilityEventContent{HistoryVisibility: event.HistoryVisibilityJoined}},
		}},
	}
}

func (wa *WhatsAppClient) callPeer(ctx context.Context, peer string) (pn, lid, dm types.JID) {
	jid, err := types.ParseJID(peer)
	if err != nil || jid.User == "" {
		return
	}
	switch jid.Server {
	case types.HiddenUserServer:
		lid = jid.ToNonAD()
		pn, _ = wa.GetStore().LIDs.GetPNForLID(ctx, lid)
	case types.DefaultUserServer:
		pn = jid.ToNonAD()
		lid, _ = wa.GetStore().LIDs.GetLIDForPN(ctx, pn)
	default:
		return
	}
	dm = lid
	if dm.IsEmpty() {
		dm = pn
	}
	return
}

func (wa *WhatsAppClient) openBridgeRoom(ctx context.Context, peer string) (req callmedia.RingRequest, err error) {
	br := wa.Main.Bridge
	dp := wa.UserLogin.User.DoublePuppet(ctx)
	if dp == nil || dp.GetMXID() != wa.UserLogin.UserMXID {
		return req, errors.New("call rooms require double puppeting")
	}
	if group, ok := groupJID(peer); ok {
		return wa.openGroupRoom(ctx, group, dp)
	}
	pn, lid, dm := wa.callPeer(ctx, peer)
	if dm.IsEmpty() {
		return req, errors.New("invalid call peer")
	}
	ghost := br.Matrix.GhostIntent(waid.MakeUserID(dm))
	as, ok := ghost.(callRoomIntent)
	if !ok {
		return req, errors.New("missing ghost intent")
	}
	if err = as.Matrix().EnsureRegistered(ctx); err != nil {
		return
	}
	name := wa.callerDisplayName(ctx, pn, lid)
	if name == "" {
		if stored, _ := br.GetExistingGhostByID(ctx, waid.MakeUserID(dm)); stored != nil {
			name = stored.Name
		}
	}
	if name == "" && !pn.IsEmpty() {
		name = "+" + pn.User
	}
	if name == "" {
		name = "WhatsApp contact"
	}
	return wa.createBridgeRoom(ctx, "WhatsApp call with "+name, ghost, dp)
}

// createBridgeRoom makes a room for the user and the ghost sending the call's
// audio. That may be the bridge bot itself, which is always in the room.
func (wa *WhatsAppClient) createBridgeRoom(ctx context.Context, name string, ghost, dp bridgev2.MatrixAPI) (req callmedia.RingRequest, err error) {
	br := wa.Main.Bridge
	bot, ok := br.Bot.(callRoomIntent)
	if !ok {
		return req, errors.New("call rooms need an appservice bot")
	}
	// ASIntent.CreateRoom unconditionally adds encryption when the bridge
	// default is on. Use the bot client directly. Keep the request alive long
	// enough to record a late room ID even if the caller hangs up.
	client := bot.Matrix().Client
	if ctx.Err() != nil {
		return req, ctx.Err()
	}
	createCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	resp, err := client.CreateRoom(createCtx, bridgeRoomRequest(name))
	if err != nil {
		return req, err
	}
	room := resp.RoomID
	req = callmedia.RingRequest{RoomID: string(room), ParticipantMXID: string(ghost.GetMXID()), TargetMXID: string(dp.GetMXID())}
	if err = wa.Main.callDB.addRoom(createCtx, req); err != nil {
		return
	}
	// Returning req even on error transfers cleanup to the call worker.
	for _, member := range []id.UserID{ghost.GetMXID(), dp.GetMXID()} {
		if member == br.Bot.GetMXID() {
			continue
		}
		if err = br.Bot.EnsureInvited(ctx, room, member); err != nil {
			return
		}
	}
	if ghost.GetMXID() != br.Bot.GetMXID() {
		if err = ghost.EnsureJoined(ctx, room); err != nil {
			return
		}
	}
	if err = dp.EnsureJoined(ctx, room); err != nil {
		return
	}
	if ghost.GetMXID() != br.Bot.GetMXID() { // a group call is not a direct chat
		wa.Main.markCallDirect(ctx, dp, room, ghost.GetMXID())
	}
	state, err := client.State(ctx, room)
	if err != nil {
		return req, err
	}
	if ghost.GetMXID() == br.Bot.GetMXID() {
		return req, checkCallRoom(state, br.Bot.GetMXID(), dp.GetMXID())
	}
	return req, checkBridgeRoom(state, br.Bot.GetMXID(), ghost.GetMXID(), dp.GetMXID())
}

// Element only shows an incoming voice call in rooms listed in m.direct, and
// "Group call started" elsewhere. The call works either way, so don't fail it.
func (wc *WhatsAppConnector) markCallDirect(ctx context.Context, dp bridgev2.MatrixAPI, room id.RoomID, ghost id.UserID) {
	marker, ok := dp.(bridgev2.MarkAsDMMatrixAPI)
	if !ok {
		return
	}
	wc.callDirectLock.Lock()
	defer wc.callDirectLock.Unlock()
	if err := marker.MarkAsDM(ctx, room, ghost); err != nil {
		zerolog.Ctx(ctx).Warn().Msg("Could not mark the call room as a direct chat")
		zerolog.Ctx(ctx).Debug().Err(err).Msg("Direct chat update failed")
	}
}

// Drop the finished room again, or the list grows with every call and clients
// may open the dead room instead of the contact's portal.
func (wc *WhatsAppConnector) unmarkCallDirect(ctx context.Context, req callmedia.RingRequest) {
	user, err := wc.Bridge.GetExistingUserByMXID(ctx, id.UserID(req.TargetMXID))
	if err != nil || user == nil {
		return
	}
	dp, ok := user.DoublePuppet(ctx).(callRoomIntent)
	if !ok {
		return
	}
	wc.callDirectLock.Lock()
	defer wc.callDirectLock.Unlock()
	if err = removeDirectChat(ctx, dp.Matrix().Client, id.RoomID(req.RoomID)); err != nil {
		zerolog.Ctx(ctx).Debug().Err(err).Msg("Could not remove the call room from direct chats")
	}
}

func removeDirectChat(ctx context.Context, user *mautrix.Client, room id.RoomID) error {
	var chats event.DirectChatsEventContent
	err := user.GetAccountData(ctx, event.AccountDataDirectChats.Type, &chats)
	if errors.Is(err, mautrix.MNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	changed := false
	for mxid, rooms := range chats {
		if !slices.Contains(rooms, room) {
			continue
		}
		changed = true
		rooms = slices.DeleteFunc(rooms, func(r id.RoomID) bool { return r == room })
		if len(rooms) == 0 {
			delete(chats, mxid)
		} else {
			chats[mxid] = rooms
		}
	}
	if !changed {
		return nil
	}
	return user.SetAccountData(ctx, event.AccountDataDirectChats.Type, &chats)
}

var errEncryptedCallRoom = errors.New("homeserver forced encryption in the call room")

// Synapse can force encryption even with no encryption in initial_state.
func checkBridgeRoom(state mautrix.RoomStateMap, bot, ghost, user id.UserID) error {
	if err := checkCallRoom(state, bot, ghost, user); err != nil {
		return err
	}
	if bot == ghost || bot == user || ghost == user {
		return errors.New("missing member in call room")
	}
	return nil
}

func checkCallRoom(state mautrix.RoomStateMap, members ...id.UserID) error {
	join := state[event.StateJoinRules][""]
	if len(state[event.StateEncryption]) != 0 {
		return errEncryptedCallRoom
	}
	if join == nil || join.Content.AsJoinRules().JoinRule != event.JoinRuleInvite {
		return errors.New("call room must be unencrypted and invite-only")
	}
	want := make(map[id.UserID]bool)
	for _, member := range members {
		want[member] = true
	}
	for mxid, member := range state[event.StateMember] {
		if member.Content.AsMember().Membership == event.MembershipJoin {
			if !want[id.UserID(mxid)] {
				return errors.New("unexpected member in call room")
			}
			delete(want, id.UserID(mxid))
		}
	}
	if len(want) != 0 {
		return errors.New("missing member in call room")
	}
	return nil
}

// Remove stale RTC state before members leave. Use the creating bot, which
// still has moderation rights when the login or double puppet has gone away.
// Leave last so a partial failure can be retried, even after a restart.
func (wc *WhatsAppConnector) removeBridgeRoom(ctx context.Context, req callmedia.RingRequest) error {
	err := wc.deleteBridgeRoom(ctx, req)
	if err != nil {
		go retryRoomCleanup(wc.Bridge.BackgroundCtx, wc.Config.CallBridge.CleanupRetryInterval, func(ctx context.Context) error {
			return wc.deleteBridgeRoom(ctx, req)
		})
	}
	return err
}

// Only failed deletions reach this timer. There is no live-call deadline.
func retryRoomCleanup(ctx context.Context, interval time.Duration, remove func(context.Context) error) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
			attempt, cancel := context.WithTimeout(ctx, cleanupTimeout)
			err := remove(attempt)
			cancel()
			if err == nil {
				return
			}
		}
	}
}

func (wc *WhatsAppConnector) deleteBridgeRoom(ctx context.Context, req callmedia.RingRequest) error {
	bot, ok := wc.Bridge.Bot.(callRoomIntent)
	if !ok {
		return errors.New("missing bot intent")
	}
	if err := emptyBridgeRoom(ctx, bot.Matrix().Client, id.RoomID(req.RoomID)); err != nil {
		return err
	}
	wc.unmarkCallDirect(ctx, req)
	return wc.callDB.dropRoom(ctx, req.RoomID)
}

func emptyBridgeRoom(ctx context.Context, bot *mautrix.Client, room id.RoomID) error {
	state, err := bot.State(ctx, room)
	if errors.Is(err, mautrix.MNotFound) || errors.Is(err, mautrix.MForbidden) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, name := range callRoomMemberEvents {
		for _, evt := range state[event.Type{Type: name, Class: event.StateEventType}] {
			if len(evt.Content.Raw) == 0 {
				continue
			}
			if _, err = bot.RedactEvent(ctx, room, evt.ID); err != nil && !errors.Is(err, mautrix.MNotFound) {
				return err
			}
		}
	}
	for mxid, member := range state[event.StateMember] {
		if id.UserID(mxid) == bot.UserID {
			continue
		}
		switch member.Content.AsMember().Membership {
		case event.MembershipJoin, event.MembershipInvite:
			if _, err = bot.KickUser(ctx, room, &mautrix.ReqKickUser{UserID: id.UserID(mxid), Reason: "WhatsApp call ended"}); err != nil {
				return err
			}
		}
	}
	_, err = bot.LeaveRoom(ctx, room)
	return err
}
