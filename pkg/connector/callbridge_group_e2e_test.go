//go:build rtccall_e2e

package connector

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// toneGroup is a WhatsApp group call whose mixed audio is a tone.
type toneGroup struct{ *toneCall }

func (c toneGroup) GroupJID() string                                        { return familyGroup.String() }
func (c toneGroup) JoinRecoveryData() []byte                                { return []byte("{}") }
func (c toneGroup) Participants() []callmedia.GroupParticipant              { return nil }
func (c toneGroup) WaitAnswered(ctx context.Context) (callmedia.Leg, error) { return c.Answer(ctx) }
func (c toneGroup) Answer(context.Context) (callmedia.Leg, error) {
	close(c.answered)
	return c, nil
}

type toneGroups struct {
	toneCalls
	handlers callmedia.GroupHandlers
}

func (f *toneGroups) OnGroup(h callmedia.GroupHandlers) { f.handlers = h }
func (f *toneGroups) PlaceGroup(_ context.Context, group string, _ []string) (callmedia.OutgoingCall, error) {
	c := newToneCall(group)
	f.placed <- c
	return toneGroup{c}, nil
}

// Like TestE2ECallBridge, for a group: the bot carries the audio, the room is
// not a direct chat, and the closing notice reaches the management room.
func TestE2EGroupCall(t *testing.T) {
	env := map[string]string{}
	for _, name := range []string{"E2E_HOMESERVER", "E2E_SERVER_NAME", "E2E_AS_TOKEN", "E2E_ELEMENT", "PLAYWRIGHT_DIR"} {
		if env[name] = os.Getenv(name); env[name] == "" {
			t.Skipf("%s is not set, see pkg/rtccall/testdata/e2e/README.md", name)
		}
	}
	log := zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.InfoLevel)
	if os.Getenv("E2E_DEBUG") != "" {
		log = log.Level(zerolog.DebugLevel)
	}
	ctx := log.WithContext(t.Context())

	user, err := mautrix.NewClient(env["E2E_HOMESERVER"], "", "")
	mustCall(t, err)
	name := fmt.Sprintf("group%d", time.Now().UnixMilli())
	reg, err := user.RegisterDummy(ctx, &mautrix.ReqRegister[any]{Username: name, Password: "correct horse " + name})
	mustCall(t, err)
	user.UserID, user.AccessToken, user.DeviceID = reg.UserID, reg.AccessToken, reg.DeviceID

	db, err := dbutil.NewWithDialect("file:"+filepath.Join(t.TempDir(), "bridge.db")+"?_txlock=immediate", "sqlite3-fk-wal")
	mustCall(t, err)
	defer db.Close()
	cfg := &bridgeconfig.Config{}
	cfg.Homeserver.Address, cfg.Homeserver.Domain = env["E2E_HOMESERVER"], env["E2E_SERVER_NAME"]
	cfg.AppService.ID, cfg.AppService.ASToken, cfg.AppService.HSToken = "testbridge", env["E2E_AS_TOKEN"], "unused"
	cfg.AppService.Bot.Username, cfg.AppService.UsernameTemplate = "whatsappbot", "whatsapp_{{.}}"
	cfg.Matrix.SyncDirectChatList = true
	cfg.Encryption.Allow, cfg.Encryption.Default = true, true
	mx := matrix.NewConnector(cfg)
	wc := &WhatsAppConnector{}
	wc.Config.CallBridge = CallBridgeConfig{
		Enabled: true, RingTimeout: 45 * time.Second, CleanupRetryInterval: time.Minute,
		GroupCalls: CallBridgeGroupConfig{Enabled: true, ConfirmAbove: 5},
	}
	br := bridgev2.NewBridge("whatsapp", db, log, &cfg.Bridge, mx, wc, func(br *bridgev2.Bridge) bridgev2.CommandProcessor { return commands.NewProcessor(br) })
	br.BackgroundCtx = ctx
	mx.AS.DoublePuppetValue = "mautrix-whatsapp" // set by mxmain
	mustCall(t, br.DB.Upgrade(ctx))
	mustCall(t, mx.StateStore.Upgrade(ctx))
	mustCall(t, wc.startCallBridge(ctx))
	bot := br.Bot.(callRoomIntent).Matrix()
	mustCall(t, bot.EnsureRegistered(ctx))

	owner, err := br.GetUserByMXID(ctx, user.UserID)
	mustCall(t, err)
	owner.AccessToken = user.AccessToken
	management, err := user.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Management", Preset: "private_chat", Invite: []id.UserID{bot.UserID}})
	mustCall(t, err)
	_, err = bot.Client.JoinRoomByID(ctx, management.RoomID)
	mustCall(t, err)
	owner.ManagementRoom = management.RoomID
	login := &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{BridgeID: br.ID, ID: "one", UserMXID: user.UserID, Metadata: &waid.UserLoginMetadata{}},
		Bridge:    br, User: owner, Log: log,
	}
	mustCall(t, br.DB.UserLogin.Insert(ctx, login.UserLogin))
	mustCall(t, wc.callDB.opt(ctx, login.ID, true))
	mustCall(t, wc.callGroups.set(ctx, login.ID, familyGroup, true))

	phone := &toneGroups{toneCalls: toneCalls{placed: make(chan *toneCall, 1)}}
	wa := &WhatsAppClient{Main: wc, UserLogin: login, Client: &whatsmeow.Client{Store: store.NoopDevice}}
	mustCall(t, br.DB.Portal.Insert(ctx, &database.Portal{
		BridgeID: br.ID, PortalKey: wa.makeWAPortalKey(familyGroup), Name: "Family", Metadata: &waid.PortalMetadata{},
	}))
	wa.connectCalls(ctx, callFactories{
		whatsapp: func(*whatsmeow.Client, zerolog.Logger) callmedia.WhatsAppCalls { return phone },
		matrix:   newMatrixCalls,
	})
	run := wa.calls.active.Load()
	if run == nil || run.groups == nil {
		t.Fatal("group calls did not attach")
	}
	defer wa.disconnectCalls()
	rooms := make(chan callmedia.RingRequest, 4)
	open := run.open
	run.open = func(ctx context.Context, peer string) (callmedia.RingRequest, error) {
		req, err := open(ctx, peer)
		rooms <- req
		return req, err
	}

	cmd := exec.Command("node", "../rtccall/testdata/e2e/driver.mjs")
	cmd.Env = append(os.Environ(), fmt.Sprintf("MIC_HZ=%v", e2eMicHz))
	cmd.Stderr = os.Stderr
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	mustCall(t, cmd.Start())
	defer func() { in.Close(); _ = cmd.Wait() }()
	pipe := bufio.NewReader(out)
	(&e2eBrowser{t, in, pipe}).do("login", map[string]any{"url": env["E2E_ELEMENT"], "user": name, "password": "correct horse " + name})

	for _, incoming := range []bool{true, false} {
		t.Run(map[bool]string{true: "Incoming", false: "Outgoing"}[incoming], func(t *testing.T) {
			element := &e2eBrowser{t, in, pipe}
			var call *toneCall
			if incoming {
				if !phone.handlers.Wanted(familyGroup.String()) || phone.handlers.Wanted(workGroup.String()) {
					t.Fatal("wrong groups ring")
				}
				call = newToneCall(name)
				phone.handlers.Ring(toneGroup{call})
			} else if !run.launch(familyGroup.String(), nil, []string{"1@lid", "2@lid"}) {
				t.Fatal("outgoing call refused")
			}
			t.Log("Element shows:", element.do("waitRing", nil).Text)
			req := <-rooms
			room := id.RoomID(req.RoomID)
			if req.ParticipantMXID != string(bot.UserID) {
				t.Error("audio does not come from the bot")
			}
			var title event.RoomNameEventContent
			if err := user.StateEvent(ctx, room, event.StateRoomName, "", &title); err != nil || title.Name != "WhatsApp group call: Family" {
				t.Error("room name", title.Name, err)
			}
			members, err := user.JoinedMembers(ctx, room)
			mustCall(t, err)
			if len(members.Joined) != 2 {
				t.Error("others in the call room", len(members.Joined))
			}
			chats := map[string][]id.RoomID{}
			_ = user.GetAccountData(ctx, event.AccountDataDirectChats.Type, &chats)
			for _, list := range chats {
				if slices.Contains(list, room) {
					t.Error("group call room is a direct chat")
				}
			}
			if incoming && isEnded(call.answered) || !incoming && len(phone.placed) != 0 {
				t.Fatal("reached WhatsApp before the user joined")
			}
			element.do("click", map[string]any{"text": "^(join|accept|answer)"})
			if !incoming {
				select {
				case call = <-phone.placed:
				case <-time.After(30 * time.Second):
					t.Fatal("never placed")
				}
			}
			select {
			case <-call.answered:
			case <-time.After(30 * time.Second):
				t.Fatal("never answered")
			}
			time.Sleep(4 * time.Second)
			share := call.share(e2eMicHz)
			t.Logf("WhatsApp hears %.1f%% of energy at %.0f Hz", share*100, e2eMicHz)
			if share < 0.9 {
				t.Error("WhatsApp did not hear the browser")
			}
			tracks := element.do("audio", nil).Tracks
			t.Log("Element hears", tracks)
			if !slices.ContainsFunc(tracks, func(tr struct{ Hz, DB float64 }) bool {
				return math.Abs(tr.Hz-e2ePeerHz) < 10 && tr.DB > -50
			}) {
				t.Error("Element did not hear WhatsApp")
			}
			call.end()
			run.workers.Wait()
			joined, err := user.JoinedRooms(ctx)
			mustCall(t, err)
			if !slices.Equal(joined.JoinedRooms, []id.RoomID{management.RoomID}) {
				t.Error("user is still in the call room")
			}
			left, err := wc.callDB.rooms(ctx)
			mustCall(t, err)
			if len(left) != 0 {
				t.Error("room record left behind")
			}
			last, err := user.Messages(ctx, management.RoomID, "", "", mautrix.DirectionBackward, nil, 1)
			mustCall(t, err)
			var notice struct{ Body, MsgType string }
			if len(last.Chunk) == 1 {
				_ = json.Unmarshal(last.Chunk[0].Content.VeryRaw, &notice)
			}
			t.Log("Notice:", notice.Body)
			if notice.MsgType != "m.notice" || !strings.HasPrefix(notice.Body, "Family: WhatsApp call ended (") {
				t.Error("wrong notice")
			}
		})
	}
}
