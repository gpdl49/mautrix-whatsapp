package connector

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

func TestGroupCallCommand(t *testing.T) {
	const ownLogin, otherLogin networkid.UserLoginID = "15550000001", "15550000002"
	ctx := t.Context()
	db, err := dbutil.NewWithDialect("file:"+filepath.Join(t.TempDir(), "bridge.db")+"?_txlock=immediate", "sqlite3-fk-wal")
	mustCall(t, err)
	defer db.Close()
	cfg := &bridgeconfig.Config{}
	cfg.Homeserver.Address, cfg.Homeserver.Domain = "http://localhost:1", "test"
	cfg.AppService.ID, cfg.AppService.Bot.Username, cfg.AppService.UsernameTemplate = "bridge", "bot", "whatsapp_{{.}}"
	cfg.Bridge.CommandPrefix = "!wa"
	wc := &WhatsAppConnector{}
	wc.Config.CallBridge = CallBridgeConfig{Enabled: true, GroupCalls: CallBridgeGroupConfig{Enabled: true, ConfirmAbove: 5}}
	br := bridgev2.NewBridge("wa", db, zerolog.Nop(), &cfg.Bridge, matrix.NewConnector(cfg), wc, func(br *bridgev2.Bridge) bridgev2.CommandProcessor { return commands.NewProcessor(br) })
	br.BackgroundCtx = ctx
	mustCall(t, br.DB.Upgrade(ctx))
	mustCall(t, wc.startCallBridge(ctx))

	load := func(mxid id.UserID, login networkid.UserLoginID) (*bridgev2.User, *WhatsAppClient) {
		t.Helper()
		user, err := br.GetUserByMXID(ctx, mxid)
		mustCall(t, err)
		mustCall(t, br.DB.UserLogin.Insert(ctx, &database.UserLogin{BridgeID: br.ID, ID: login, UserMXID: mxid, Metadata: &waid.UserLoginMetadata{}}))
		loaded, err := br.GetExistingUserLoginByID(ctx, login)
		mustCall(t, err)
		return user, loaded.Client.(*WhatsAppClient)
	}
	owner, wa := load("@owner:test", ownLogin)
	_, otherWA := load("@other:test", otherLogin)
	server := &groupServer{}
	owner.ManagementRoom = "!management:test"
	for _, handle := range []func(*commands.Event){fnCallReply, fnCallBridge} {
		for _, room := range []id.RoomID{"!shared:test", owner.ManagementRoom} {
			server.messages = nil
			handle(&commands.Event{Bot: &fakeMatrixUser{mxid: "@bot:test", server: server}, Bridge: br, User: owner, OrigRoomID: room, RoomID: owner.ManagementRoom, Args: []string{"show"}, Ctx: ctx})
			if len(server.messages) != 1 || strings.Contains(server.messages[0], string(ownLogin)) != (room == owner.ManagementRoom) {
				t.Fatalf("unexpected login disclosure in %s", room)
			}
		}
	}
	portal := func(jid types.JID) *bridgev2.Portal {
		return &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: waid.MakePortalID(jid)}}}
	}
	family := portal(familyGroup)
	people, problem := 3, ""
	lookup := groupMembers
	defer func() { groupMembers = lookup }()
	groupMembers = func(_ context.Context, asked *WhatsAppClient, group types.JID) (members []string, _ string) {
		if asked != wa || group != familyGroup {
			t.Error("looked up the wrong group or login")
		}
		for i := range people {
			members = append(members, fmt.Sprintf("%d@lid", i))
		}
		return members, problem
	}
	in := func(portal *bridgev2.Portal, line string) string {
		t.Helper()
		log := zerolog.Nop()
		server.messages = nil
		fnGroupCall(&commands.Event{
			Bot: &fakeMatrixUser{mxid: "@bot:test", server: server}, Bridge: br, Portal: portal, User: owner,
			OrigRoomID: "!r", Args: strings.Fields(line), Ctx: ctx, Log: &log,
		})
		if len(server.messages) != 1 {
			t.Fatal(line, "replied", server.messages)
		}
		return server.messages[0]
	}
	check := func(line, want string) {
		t.Helper()
		if got := in(family, line); !strings.Contains(got, want) {
			t.Fatalf("%q: %s", line, got)
		}
	}
	wanted := func(login networkid.UserLoginID) bool {
		t.Helper()
		groups, err := wc.callGroups.wanted(ctx, login)
		mustCall(t, err)
		return groups[familyGroup]
	}

	check("", "must be active")
	check("bogus", "Usage")
	check("ring", "Usage")

	// !wa call: DMs dial, groups point to group-call, link is the old invite.
	dm := portal(types.NewJID("15550000009", types.DefaultUserServer))
	dm.RoomType, dm.Receiver = database.RoomTypeDM, ownLogin
	dm.Bridge, family.Bridge = br, br
	call := func(portal *bridgev2.Portal, line, want string) {
		t.Helper()
		log := zerolog.Nop()
		server.messages = nil
		fnCall(&commands.Event{
			Bot: &fakeMatrixUser{mxid: "@bot:test", server: server}, Bridge: br, Portal: portal, User: owner,
			OrigRoomID: "!r", Args: strings.Fields(line), Ctx: ctx, Log: &log,
		})
		if len(server.messages) != 1 || !strings.Contains(server.messages[0], want) {
			t.Fatalf("call %q: %v", line, server.messages)
		}
	}
	call(dm, "bogus", "Usage")
	call(dm, "video now", "Usage")
	call(family, "", "`!wa group-call`")
	call(family, "video", "`!wa group-call`")
	call(dm, "video", "Video calling is disabled")
	call(dm, "", "Call bridge for your login is off")
	call(dm, "link", "not logged into WhatsApp")
	wc.Config.CallBridge.Video = true
	call(dm, "VIDEO", "Call bridge for your login is off")
	wc.Config.CallBridge.Video = false
	dm.Receiver = otherLogin
	call(dm, "", "not logged into WhatsApp")
	dm.Receiver = ownLogin
	contact := types.NewJID("15550000009", types.DefaultUserServer)
	if got := in(portal(contact), "ring on"); !strings.Contains(got, "in a WhatsApp group") {
		t.Fatal(got)
	}
	// The setting is saved for an idle login, but says that nothing rings.
	check("ring on", "nothing rings yet")
	if !wanted(ownLogin) {
		t.Fatal("not saved")
	}
	check("start", "must be active")
	// Someone else's login is not recognised, so it is never touched.
	check(string(otherLogin)+" ring on", "Usage")
	check(string(otherLogin)+" ring off", "Usage")
	if wanted(otherLogin) || otherWA.calls.active.Load() != nil || !wanted(ownLogin) {
		t.Fatal("reached another user's login")
	}
	if got := in(family, "show"); !strings.Contains(got, "your login: on") || strings.Contains(got, string(ownLogin)) {
		t.Fatal(got)
	}
	check("+"+string(ownLogin)+" RING OFF", "no longer ring")
	if wanted(ownLogin) {
		t.Fatal("still on")
	}
	problem = "This login is not in the group."
	check("ring on", problem)
	if wanted(ownLogin) {
		t.Fatal("saved for a group the login is not in")
	}
	problem = ""

	_, f := testGroupCalls(t)
	f.r.loggedIn = func() bool { return true }
	wa.attachGroups(ctx, f.r)
	wa.calls.active.Store(f.r)
	check("ring on", "will ring")
	if !wa.ringingGroup(familyGroup) {
		t.Fatal("running bridge did not pick it up")
	}
	people = 6
	check("", "`!wa group-call 6`")
	check("start", "`!wa group-call 6`")
	check("5", "ring all 6")
	check("start 5", "ring all 6")
	if len(f.rings) != 0 {
		t.Fatal("rang without confirmation")
	}
	check("6", "ring the 6 other people")
	receiveCall(t, f.rings)
	check("start 6", "busy")
	close(f.matrix.answer)
	if got := receiveCall(t, f.members); len(got) != 6 || !slices.Contains(got, "5@lid") {
		t.Fatal(got)
	}
	close(f.wa.answer)
	receiveCall(t, f.wa.leg.read)
	close(f.wa.leg.done)
	f.checkFinished(t)

	wc.Config.CallBridge.GroupCalls.Enabled = false
	check("", "disabled by the administrator")

	// With two logins it must be told which one.
	wc.Config.CallBridge.GroupCalls.Enabled = true
	load("@owner:test", "15550000003")
	check("show", "several WhatsApp logins")
	check(string(ownLogin)+" show", "your login: on")
	check(string(ownLogin), "ring all 6")
}
