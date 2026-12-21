package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

var (
	familyGroup = types.NewJID("120363000000000001", types.GroupServer)
	workGroup   = types.NewJID("120363000000000002", types.GroupServer)
)

// fakeGroupCalls adds the optional group interface to the 1:1 fake.
type fakeGroupCalls struct {
	*fakeCalls
	handlers callmedia.GroupHandlers
	members  chan []string
	refuse   error
}

func (f *fakeGroupCalls) OnGroup(h callmedia.GroupHandlers) { f.handlers = h }
func (f *fakeGroupCalls) PlaceGroup(_ context.Context, group string, members []string) (callmedia.OutgoingCall, error) {
	f.members <- members
	if f.refuse != nil {
		return nil, f.refuse
	}
	return &fakeGroupRinging{f.wa}, nil
}

type fakeGroupRinging struct{ *fakeRinging }

func (f *fakeGroupRinging) GroupJID() string         { return familyGroup.String() }
func (f *fakeGroupRinging) JoinRecoveryData() []byte { return []byte("joined-" + f.key) }
func (f *fakeGroupRinging) Answer(ctx context.Context) (callmedia.Leg, error) {
	f.accepted.Add(1)
	return f.WaitAnswered(ctx)
}
func (f *fakeGroupRinging) WaitAnswered(ctx context.Context) (callmedia.Leg, error) {
	leg, err := f.fakeRinging.WaitAnswered(ctx)
	if err != nil {
		return nil, err
	}
	return &fakeGroupLeg{leg.(*fakeCallLeg)}, nil
}

type fakeGroupLeg struct{ *fakeCallLeg }

func (*fakeGroupLeg) Participants() []callmedia.GroupParticipant {
	return []callmedia.GroupParticipant{{ID: "1@lid", Connected: true}, {ID: "2@lid", Connected: true}, {ID: "3@lid"}}
}

func testGroupStore(t *testing.T, s *callBridgeStore) *callGroupStore {
	t.Helper()
	db := s.db.Child("homestacks_call_group_version", callGroupUpgrades, dbutil.NoopLogger)
	mustCall(t, db.Upgrade(t.Context()))
	return &callGroupStore{db, s.bridge}
}

func testGroupCalls(t *testing.T) (*WhatsAppClient, *fakeGroupCalls) {
	t.Helper()
	s := testCallStore(t)
	f := &fakeGroupCalls{fakeCalls: testCalls(t, s, "one"), members: make(chan []string, 1)}
	f.r.wa, f.r.cfg.GroupCalls = f, CallBridgeGroupConfig{Enabled: true, ConfirmAbove: 5}
	wc := &WhatsAppConnector{callDB: s, callGroups: testGroupStore(t, s)}
	wc.Config.CallBridge = f.r.cfg
	wa := &WhatsAppClient{Main: wc, UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "one", Metadata: &waid.UserLoginMetadata{}}}}
	return wa, f
}

func (f *fakeGroupCalls) recovery(t *testing.T) string {
	t.Helper()
	rows, err := f.r.store.pending(t.Context(), "one")
	mustCall(t, err)
	if len(rows) != 1 {
		t.Fatalf("%d recovery records", len(rows))
	}
	return string(rows[0].data)
}

func TestGroupCallConfig(t *testing.T) {
	var cfg Config
	mustCall(t, yaml.Unmarshal([]byte(ExampleConfig), &cfg))
	if cfg.CallBridge.GroupCalls != (CallBridgeGroupConfig{ConfirmAbove: 5}) {
		t.Fatalf("wrong defaults %+v", cfg.CallBridge.GroupCalls)
	}
	if yaml.Unmarshal([]byte("call_bridge:\n    group_calls:\n        confirm_above: -1"), &cfg) == nil {
		t.Fatal("negative limit accepted")
	}
}

func TestGroupCallSwitchAndOptIn(t *testing.T) {
	ctx := t.Context()
	wa, f := testGroupCalls(t)
	mustCall(t, wa.Main.callGroups.set(ctx, "one", familyGroup, true))
	mustCall(t, wa.Main.callGroups.set(ctx, "two", workGroup, true))

	f.r.cfg.GroupCalls.Enabled = false
	wa.attachGroups(ctx, f.r)
	if f.handlers.Wanted != nil || f.r.groups != nil {
		t.Fatal("attached with the switch off")
	}
	wa.calls.active.Store(f.r)
	if wa.ringingGroup(familyGroup) {
		t.Fatal("auto-reply skipped with the switch off")
	}
	f.r.cfg.GroupCalls.Enabled = true
	f.r.wa = f.fakeCalls // an adapter without group support
	wa.attachGroups(ctx, f.r)
	if f.r.groups != nil {
		t.Fatal("attached without support")
	}
	f.r.wa = f
	wa.attachGroups(ctx, f.r)
	want := func(group types.JID) bool {
		t.Helper()
		if f.handlers.Wanted(group.String()) != wa.ringingGroup(group) {
			t.Fatal("ringing and auto-reply disagree")
		}
		return wa.ringingGroup(group)
	}
	if !want(familyGroup) || want(workGroup) || f.handlers.Wanted("") || f.handlers.Wanted("1@s.whatsapp.net") {
		t.Fatal("wrong groups ring")
	}
	mustCall(t, wa.setGroupRing(ctx, workGroup, true))
	mustCall(t, wa.setGroupRing(ctx, familyGroup, false))
	mustCall(t, wa.setGroupRing(ctx, workGroup, true))
	if want(familyGroup) || !want(workGroup) {
		t.Fatal("change did not take effect at once")
	}
	saved, err := wa.Main.callGroups.wanted(ctx, "one")
	mustCall(t, err)
	if len(saved) != 1 || !saved[workGroup] {
		t.Fatal(saved)
	}
	_, err = f.r.store.db.Exec(ctx, "DELETE FROM user_login WHERE id='one'")
	mustCall(t, err)
	saved, err = wa.Main.callGroups.wanted(ctx, "one")
	mustCall(t, err)
	other, err := wa.Main.callGroups.wanted(ctx, "two")
	mustCall(t, err)
	if len(saved) != 0 || !other[workGroup] {
		t.Fatal("settings not tied to their login")
	}
}

func TestGroupCallAutoReply(t *testing.T) {
	wa, f := testGroupCalls(t)
	wa.Main.Bridge = &bridgev2.Bridge{BackgroundCtx: t.Context()}
	wa.Client = &whatsmeow.Client{}
	wa.Main.Config.CallAutoReply = CallAutoReplyConfig{Enabled: true, IncludeGroupCalls: true, Message: "hello"}
	mustCall(t, wa.Main.callGroups.set(t.Context(), "one", familyGroup, true))
	wa.attachGroups(t.Context(), f.r)
	wa.calls.active.Store(f.r)
	for _, group := range []types.JID{familyGroup, workGroup} {
		meta := types.BasicCallMeta{Timestamp: time.Now(), CallID: t.Name() + time.Now().String(), GroupJID: group}
		replied := make(chan struct{}, 2)
		reply := func(context.Context, types.BasicCallMeta, string, string) { replied <- struct{}{} }
		wa.routeCallReply(&events.CallOffer{BasicCallMeta: meta}, reply)
		// The reply path marks the call before returning.
		marked := !callReplies.markCall(time.Now(), "one", meta.CallID)
		if marked != (group == workGroup) {
			t.Fatal("auto-reply took the wrong group", group)
		}
	}
}

func TestGroupCallIncoming(t *testing.T) {
	for _, end := range []string{"joined", "ignored", "failed", "elsewhere"} {
		t.Run(end, func(t *testing.T) {
			wa, f := testGroupCalls(t)
			wa.attachGroups(t.Context(), f.r)
			f.r.cfg.RingTimeout = 300 * time.Millisecond
			f.wa.key = t.Name() + time.Now().String()
			f.wa.fail = end == "failed"
			offer := &fakeGroupRinging{f.wa}
			f.handlers.Ring(offer)
			f.handlers.Ring(offer) // the same offer again
			if req := receiveCall(t, f.rings); req.ParticipantMXID != "@ghost-"+familyGroup.String() {
				t.Fatal("room opened for", req.ParticipantMXID)
			}
			receiveCall(t, f.matrix.waiting)
			if f.recovery(t) != "recovery-"+f.wa.key {
				t.Fatal("ringing call would be left after a crash")
			}
			want := ""
			switch end {
			case "ignored":
				want = "not answered here"
			case "elsewhere":
				f.wa.reason = "accepted_elsewhere"
				close(f.wa.ended)
				want = "another device"
			default:
				close(f.matrix.answer)
				receiveCall(t, f.wa.waiting)
				if f.recovery(t) != "joined-"+f.wa.key {
					t.Fatal("joined call would leak after a crash")
				}
				close(f.wa.answer)
				want = "Could not join"
			}
			if end == "joined" {
				receiveCall(t, f.wa.leg.read)
				if people, ok := f.r.groups.participants(familyGroup); !ok || len(people) != 3 {
					t.Fatal("no participants during the call")
				}
				if _, ok := f.r.groups.participants(workGroup); ok {
					t.Fatal("participants shown in another group")
				}
				close(f.wa.leg.done)
				want = "ended ("
			}
			if body := f.checkFinished(t); !strings.Contains(body, want) {
				t.Fatal(body)
			}
			if f.fallback.Load() != 0 {
				t.Fatal("texted the caller")
			}
			if _, ok := f.r.groups.participants(familyGroup); ok {
				t.Fatal("participants kept after the call")
			}
			if len(f.rings) != 0 {
				t.Fatal("rang twice")
			}
		})
	}
}

func TestGroupCallNeedsStoredRecovery(t *testing.T) {
	wa, f := testGroupCalls(t)
	wa.attachGroups(t.Context(), f.r)
	f.r.start(familyGroup.String(), &fakeGroupRinging{f.wa})
	receiveCall(t, f.matrix.waiting)
	_, err := f.r.store.db.Exec(t.Context(), "DELETE FROM homestacks_call_bridge_wa")
	mustCall(t, err)
	close(f.matrix.answer)
	f.checkFinished(t)
	if f.wa.accepted.Load() != 0 {
		t.Fatal("joined a call that a restart could not leave")
	}
}

func TestGroupCallOutgoing(t *testing.T) {
	members := []string{"1@lid", "2@lid", "3@lid"}
	for _, end := range []string{"connected", "existing", "nobody"} {
		t.Run(end, func(t *testing.T) {
			wa, f := testGroupCalls(t)
			wa.attachGroups(t.Context(), f.r)
			want := "ended ("
			switch end {
			case "existing":
				f.refuse = fmt.Errorf("refused: %w", callmedia.ErrGroupHasCall)
				want = "already in a call"
			case "nobody":
				f.r.cfg.RingTimeout = 200 * time.Millisecond
				want = "Nobody joined"
			}
			if !f.r.launch(familyGroup.String(), nil, members) {
				t.Fatal("not started")
			}
			receiveCall(t, f.matrix.waiting)
			if len(f.members) != 0 {
				t.Fatal("rang people before the user joined")
			}
			// The login's one slot covers 1:1 and group calls.
			if f.r.start("peer", nil) {
				t.Fatal("second call accepted")
			}
			close(f.matrix.answer)
			if got := receiveCall(t, f.members); !slices.Equal(got, members) || len(f.placed) != 0 {
				t.Fatal("rang", got)
			}
			if end == "connected" {
				close(f.wa.answer)
				receiveCall(t, f.wa.leg.read)
				close(f.matrix.leg.done)
			}
			if body := f.checkFinished(t); !strings.Contains(body, want) {
				t.Fatal(body)
			}
			if end == "nobody" && f.wa.cancelled.Load() != 1 {
				t.Fatal("still ringing")
			}
		})
	}
}

func TestGroupCallMembers(t *testing.T) {
	lid := func(n int) types.JID { return types.NewJID(fmt.Sprint(n), types.HiddenUserServer) }
	pn := func(n int) types.JID { return types.NewJID(fmt.Sprint(100+n), types.DefaultUserServer) }
	info := &types.GroupInfo{Participants: []types.GroupParticipant{
		{JID: lid(1), LID: lid(1), PhoneNumber: pn(1)}, {JID: pn(2), LID: lid(2)}, {JID: pn(3)},
	}}
	device := lid(1)
	device.Device = 7
	members, ok := groupCallMembers(info, device, types.EmptyJID)
	if !ok || !slices.Equal(members, []string{"2@lid", "103@s.whatsapp.net"}) {
		t.Fatal(members, ok)
	}
	if _, ok = groupCallMembers(info, lid(9), types.EmptyJID); ok {
		t.Fatal("outsider accepted")
	}
	for _, c := range []struct {
		people, above int
		args          []string
		ok            bool
	}{
		{1, 5, nil, false}, {2, 5, nil, true}, {5, 5, nil, true}, {6, 5, nil, false}, {2, 0, nil, false},
		{6, 5, []string{"6"}, true}, {6, 5, []string{"7"}, false}, {6, 5, []string{"yes"}, false},
		{6, 5, []string{"6", "6"}, false}, {31, 5, []string{"31"}, true}, {32, 99, []string{"32"}, false},
	} {
		if got := checkGroupStart(c.people, c.above, c.args); (got == "") != c.ok {
			t.Fatal(c, got)
		}
	}
}

// groupServer is a homeserver with just enough for one call room and messages.
type groupServer struct {
	mu        sync.Mutex
	members   map[string]bool
	names     []string
	messages  []string
	encrypted bool
}

func (s *groupServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	var req struct{ Name, Body string }
	_ = json.Unmarshal(body, &req)
	switch {
	case strings.HasSuffix(r.URL.Path, "/createRoom"):
		s.names = append(s.names, req.Name)
		s.members = map[string]bool{"@bot:test": true}
		fmt.Fprint(w, `{"room_id":"!call:test"}`)
	case strings.HasSuffix(r.URL.Path, "/state"):
		state := []string{`{"type":"m.room.join_rules","state_key":"","content":{"join_rule":"invite"}}`}
		if s.encrypted {
			state = append(state, `{"type":"m.room.encryption","state_key":"","content":{}}`)
		}
		for user := range s.members {
			state = append(state, fmt.Sprintf(`{"type":"m.room.member","state_key":%q,"content":{"membership":"join"}}`, user))
		}
		fmt.Fprintf(w, "[%s]", strings.Join(state, ","))
	default:
		http.NotFound(w, r)
	}
}

type fakeMatrixUser struct {
	bridgev2.MatrixAPI
	mxid   id.UserID
	server *groupServer
	url    string
}

func (u *fakeMatrixUser) GetMXID() id.UserID { return u.mxid }
func (u *fakeMatrixUser) Matrix() *appservice.IntentAPI {
	cli, _ := mautrix.NewClient(u.url, u.mxid, "")
	return &appservice.IntentAPI{Client: cli}
}
func (u *fakeMatrixUser) EnsureInvited(_ context.Context, _ id.RoomID, user id.UserID) error {
	if user == u.mxid {
		return fmt.Errorf("invited itself")
	}
	return nil
}
func (u *fakeMatrixUser) EnsureJoined(context.Context, id.RoomID, ...bridgev2.EnsureJoinedParams) error {
	u.server.mu.Lock()
	defer u.server.mu.Unlock()
	u.server.members[string(u.mxid)] = true
	return nil
}
func (u *fakeMatrixUser) SendMessage(_ context.Context, room id.RoomID, _ event.Type, content *event.Content, _ *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	var body string
	switch msg := content.Parsed.(type) {
	case *event.MessageEventContent:
		body = msg.Body
	case **event.MessageEventContent:
		body = (*msg).Body
	}
	u.server.mu.Lock()
	defer u.server.mu.Unlock()
	u.server.messages = append(u.server.messages, room.String()+" "+body)
	return &mautrix.RespSendEvent{EventID: "$x"}, nil
}

func TestGroupCallRoomAndNotice(t *testing.T) {
	server := &groupServer{}
	web := httptest.NewServer(server)
	defer web.Close()
	wa, _ := testGroupCalls(t)
	bot := &fakeMatrixUser{mxid: "@bot:test", server: server, url: web.URL}
	owner := &fakeMatrixUser{mxid: "@owner:test", server: server}
	wa.Main.Bridge = &bridgev2.Bridge{BackgroundCtx: t.Context(), Bot: bot, Log: zerolog.Nop()}

	req, err := wa.createBridgeRoom(t.Context(), "WhatsApp group call: Family", bot, owner)
	mustCall(t, err)
	if req.RoomID != "!call:test" || req.ParticipantMXID != string(bot.mxid) || req.TargetMXID != string(owner.mxid) {
		t.Fatalf("%+v", req)
	}
	if len(server.members) != 2 || !server.members["@owner:test"] || server.names[0] != "WhatsApp group call: Family" {
		t.Fatal("wrong room", server.members, server.names)
	}
	rooms, err := wa.Main.callDB.rooms(t.Context())
	mustCall(t, err)
	if len(rooms) != 1 || rooms[0] != req {
		t.Fatal("room not tracked for cleanup")
	}
	mustCall(t, wa.Main.callDB.dropRoom(t.Context(), req.RoomID))
	server.encrypted = true
	if req, err = wa.createBridgeRoom(t.Context(), "x", bot, owner); err != errEncryptedCallRoom || req.RoomID == "" {
		t.Fatal("encrypted room accepted, or lost for cleanup", err)
	}
	mustCall(t, sendGroupNotice(t.Context(), bot, "!management:test", "Family: over"))
	if !slices.Equal(server.messages, []string{"!management:test Family: over"}) {
		t.Fatal(server.messages)
	}
	state := mautrix.RoomStateMap{
		event.StateJoinRules: {"": {Content: event.Content{Parsed: &event.JoinRulesEventContent{JoinRule: event.JoinRuleInvite}}}},
		event.StateMember:    {},
	}
	for _, user := range []id.UserID{"@bot:test", "@owner:test", "@other:test"} {
		state[event.StateMember][user.String()] = &event.Event{Content: event.Content{Parsed: &event.MemberEventContent{Membership: event.MembershipJoin}}}
	}
	if checkCallRoom(state, "@bot:test", "@owner:test") == nil {
		t.Fatal("a third person was let into the call room")
	}
	delete(state[event.StateMember], "@other:test")
	mustCall(t, checkCallRoom(state, "@bot:test", "@owner:test"))
	if checkBridgeRoom(state, "@bot:test", "@bot:test", "@owner:test") == nil {
		t.Fatal("1:1 check relaxed")
	}
}
