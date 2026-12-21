//go:build rtccall_e2e

package connector

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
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

// Everything on the Matrix side is real: the bridge's own Matrix connector and
// room handling, MatrixRTC, and Element Web in Chromium. Only the WhatsApp leg
// is made up. Setup: pkg/rtccall/testdata/e2e/README.md.

const (
	e2eMicHz  = 440.0  // the browser's microphone
	e2ePeerHz = 1000.0 // the WhatsApp contact
)

// toneCall is a WhatsApp call whose other side plays a tone.
type toneCall struct {
	peer     string
	id       string // Deduplication is process-wide, including across tests.
	video    []byte
	received chan []byte
	answered chan struct{}
	done     chan struct{}
	once     sync.Once

	mu    sync.Mutex
	next  time.Time
	n     int
	heard []float32
}

func newToneCall(peer string) *toneCall {
	return &toneCall{peer: peer, id: uuid.NewString(), received: make(chan []byte, 1), answered: make(chan struct{}), done: make(chan struct{})}
}

func (c *toneCall) ID() string                   { return c.id }
func (c *toneCall) RecoveryData() []byte         { return []byte("{}") }
func (c *toneCall) PeerJID() string              { return c.peer }
func (c *toneCall) IsVideo() bool                { return c.video != nil }
func (c *toneCall) Ended() <-chan struct{}       { return c.done }
func (c *toneCall) Done() <-chan struct{}        { return c.done }
func (c *toneCall) EndReason() string            { return "hangup" }
func (c *toneCall) end()                         { c.once.Do(func() { close(c.done) }) }
func (c *toneCall) Reject(context.Context) error { c.end(); return nil }
func (c *toneCall) Cancel(context.Context) error { c.end(); return nil }
func (c *toneCall) Hangup(context.Context) error { c.end(); return nil }
func (c *toneCall) Answer(context.Context) (callmedia.Leg, error) {
	close(c.answered)
	return c, nil
}
func (c *toneCall) WaitAnswered(ctx context.Context) (callmedia.Leg, error) { return c.Answer(ctx) }

func (c *toneCall) ReadFrame(ctx context.Context) ([]float32, error) {
	if c.next.IsZero() {
		c.next = time.Now()
	}
	c.next = c.next.Add(20 * time.Millisecond)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, io.EOF
	case <-time.After(time.Until(c.next)):
	}
	frame := make([]float32, callmedia.FrameSamples)
	for i := range frame {
		frame[i] = float32(0.3 * math.Sin(2*math.Pi*e2ePeerHz*float64(c.n)/callmedia.SampleRate))
		c.n++
	}
	return frame, nil
}

func (c *toneCall) WriteFrame(frame []float32) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.heard = append(c.heard, frame...)
	return nil
}

// share returns how much of the last two seconds' energy is at hz.
func (c *toneCall) share(hz float64) float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	pcm := c.heard[max(0, len(c.heard)-2*callmedia.SampleRate):]
	var re, im, energy float64
	for i, s := range pcm {
		sin, cos := math.Sincos(2 * math.Pi * hz * float64(i) / callmedia.SampleRate)
		re, im, energy = re+float64(s)*cos, im+float64(s)*sin, energy+float64(s)*float64(s)
	}
	if energy < 1e-3*float64(len(pcm)) || len(pcm) == 0 {
		return 0
	}
	return 2 * (re*re + im*im) / float64(len(pcm)) / energy
}

type toneCalls struct {
	incoming func(callmedia.IncomingCall)
	placed   chan *toneCall
	video    []byte
}

func (f *toneCalls) OnIncoming(fn func(callmedia.IncomingCall)) { f.incoming = fn }
func (f *toneCalls) Place(_ context.Context, peer string) (callmedia.OutgoingCall, error) {
	c := newToneCall(peer)
	c.video = f.video
	f.placed <- c
	return c, nil
}
func (f *toneCalls) EndStale(context.Context, []byte) error { return nil }
func (f *toneCalls) Close()                                 {}

type e2eBrowser struct {
	t   *testing.T
	in  io.Writer
	out *bufio.Reader
}

func (b *e2eBrowser) do(cmd string, args map[string]any) (r struct {
	OK      bool
	Error   string
	Text    string
	Tracks  []struct{ Hz, DB float64 }
	Decoded int
	Sent    int
	Codec   string
}) {
	b.t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	args["cmd"], args["name"] = cmd, "a"
	line, _ := json.Marshal(args)
	_, err := b.in.Write(append(line, '\n'))
	mustCall(b.t, err)
	data, err := b.out.ReadBytes('\n')
	mustCall(b.t, err)
	mustCall(b.t, json.Unmarshal(data, &r))
	if !r.OK {
		b.t.Fatalf("%s: %s", cmd, r.Error)
	}
	return
}

func TestE2ECallBridge(t *testing.T) { testCallBridgeE2E(t, false) }

func testCallBridgeE2E(t *testing.T, video bool) {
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
	name := fmt.Sprintf("glue%d", time.Now().UnixMilli())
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
	// As in production: everything the bridge creates is encrypted by default.
	cfg.Encryption.Allow, cfg.Encryption.Default = true, true
	mx := matrix.NewConnector(cfg)
	wc := &WhatsAppConnector{}
	wc.Config.CallBridge = CallBridgeConfig{Enabled: true, Video: video, VideoEncoders: 2, VideoHeight: 480, RingTimeout: 45 * time.Second, CleanupRetryInterval: time.Minute}
	br := bridgev2.NewBridge("whatsapp", db, log, &cfg.Bridge, mx, wc, func(br *bridgev2.Bridge) bridgev2.CommandProcessor { return commands.NewProcessor(br) })
	br.BackgroundCtx = ctx
	mx.AS.DoublePuppetValue = "mautrix-whatsapp" // set by mxmain
	mustCall(t, br.DB.Upgrade(ctx))
	mustCall(t, mx.StateStore.Upgrade(ctx))
	mustCall(t, wc.startCallBridge(ctx))
	mustCall(t, br.Bot.(callRoomIntent).Matrix().EnsureRegistered(ctx))

	owner, err := br.GetUserByMXID(ctx, user.UserID)
	mustCall(t, err)
	owner.AccessToken = user.AccessToken
	login := &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{BridgeID: br.ID, ID: "one", UserMXID: user.UserID, Metadata: &waid.UserLoginMetadata{}},
		Bridge:    br, User: owner, Log: log,
	}
	mustCall(t, br.DB.UserLogin.Insert(ctx, login.UserLogin))
	mustCall(t, wc.callDB.opt(ctx, login.ID, true))

	phone := &toneCalls{placed: make(chan *toneCall, 1)}
	if video {
		phone.video = syntheticCamera(t)
	}
	wa := &WhatsAppClient{Main: wc, UserLogin: login, Client: &whatsmeow.Client{Store: store.NoopDevice}}
	wa.connectCalls(ctx, callFactories{
		whatsapp: func(*whatsmeow.Client, zerolog.Logger) callmedia.WhatsAppCalls { return phone },
		matrix:   newMatrixCalls,
	})
	run := wa.calls.active.Load()
	if run == nil {
		t.Fatal("call bridge did not attach")
	}
	defer wa.disconnectCalls()
	notices := make(chan string, 4)
	run.notice = func(_, _, body string) { notices <- body } // portals are not under test
	rooms := make(chan callmedia.RingRequest, 4)
	open := run.open
	run.open = func(ctx context.Context, peer string) (callmedia.RingRequest, error) {
		req, err := open(ctx, peer)
		rooms <- req
		return req, err
	}

	cmd := exec.Command("node", "../rtccall/testdata/e2e/driver.mjs")
	cmd.Env = append(os.Environ(), fmt.Sprintf("MIC_HZ=%v", e2eMicHz))
	if video {
		cmd.Env = append(cmd.Env, "E2E_CAMERA=1")
	}
	cmd.Stderr = os.Stderr
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	mustCall(t, cmd.Start())
	defer func() { in.Close(); _ = cmd.Wait() }()
	element := &e2eBrowser{t, in, bufio.NewReader(out)}
	element.do("login", map[string]any{"url": env["E2E_ELEMENT"], "user": name, "password": "correct horse " + name})

	direct := func(room id.RoomID) bool {
		chats := map[string][]id.RoomID{}
		if err := user.GetAccountData(ctx, event.AccountDataDirectChats.Type, &chats); err != nil {
			return false
		}
		for _, list := range chats {
			for _, r := range list {
				if r == room {
					return true
				}
			}
		}
		return false
	}

	for i, incoming := range []bool{true, false} {
		t.Run(map[bool]string{true: "Incoming", false: "Outgoing"}[incoming], func(t *testing.T) {
			element := &e2eBrowser{t, element.in, element.out}
			peer := fmt.Sprintf("1555000%04d@s.whatsapp.net", i)
			var call *toneCall
			if incoming {
				call = newToneCall(peer)
				call.video = phone.video
				phone.incoming(call)
			} else if !run.startDirect(peer, nil, video) {
				t.Fatal("outgoing call refused")
			}
			ring := element.do("waitRing", nil)
			t.Log("Element shows:", ring.Text)
			want := "incoming voice call"
			if video {
				want = "incoming video call"
			}
			if !strings.Contains(strings.ToLower(ring.Text), want) {
				t.Errorf("expected %s", want)
			}
			room := id.RoomID((<-rooms).RoomID)
			if !direct(room) {
				t.Error("call room is not a direct chat")
			}
			if incoming && isEnded(call.answered) || !incoming && len(phone.placed) != 0 {
				t.Fatal("reached WhatsApp before the user joined")
			}
			element.do("click", map[string]any{"text": "^(join|accept|answer)"})
			if !incoming {
				call = <-phone.placed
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
			heard := false
			tracks := element.do("audio", nil).Tracks
			for _, tr := range tracks {
				heard = heard || math.Abs(tr.Hz-e2ePeerHz) < 10 && tr.DB > -50
			}
			t.Log("Element hears", tracks)
			if !heard {
				t.Error("Element did not hear WhatsApp")
			}
			if video {
				verifyCameras(t, element, call)
			}
			call.end() // the contact hangs up
			select {
			case body := <-notices:
				t.Log(body)
				if !strings.HasPrefix(body, "WhatsApp call ended (") {
					t.Error("wrong notice")
				}
			case <-time.After(30 * time.Second):
				t.Fatal("call did not finish")
			}
			run.workers.Wait()
			if direct(room) {
				t.Error("finished call is still a direct chat")
			}
			joined, err := user.JoinedRooms(ctx)
			mustCall(t, err)
			if len(joined.JoinedRooms) != 0 {
				t.Error("user is still in the call room")
			}
			left, err := wc.callDB.rooms(ctx)
			mustCall(t, err)
			if len(left) != 0 {
				t.Error("room record left behind")
			}
		})
	}
}
