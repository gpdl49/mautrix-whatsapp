//go:build rtccall_e2e

package rtccall

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// These tests ring a real Element Web in headless Chromium, through a real
// Synapse, lk-jwt-service and LiveKit. See testdata/e2e/README.md.

func env(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Skipf("%s is not set, see testdata/e2e/README.md", name)
	}
	return v
}

const (
	micHz    = 440.0  // what the browser's microphone plays
	bridgeHz = 1000.0 // what the bridge plays
)

type stack struct {
	t      *testing.T
	as     *appservice.AppService
	client *Client
	driver *driver
	server string
	hs     string
}

func newStack(t *testing.T) *stack {
	hs := env(t, "E2E_HOMESERVER")
	s := &stack{t: t, hs: hs, server: env(t, "E2E_SERVER_NAME")}
	reg := &appservice.Registration{
		ID: "testbridge", AppToken: env(t, "E2E_AS_TOKEN"), ServerToken: "unused", SenderLocalpart: "whatsappbot",
	}
	var err error
	s.as, err = appservice.CreateFull(appservice.CreateOpts{Registration: reg, HomeserverDomain: s.server, HomeserverURL: hs})
	if err != nil {
		t.Fatal(err)
	}
	s.as.Log = zerolog.Nop()
	log := zerolog.New(zerolog.NewTestWriter(t)).With().Timestamp().Logger()
	if os.Getenv("E2E_DEBUG") == "" {
		log = log.Level(zerolog.InfoLevel)
	}
	s.client = New(Config{Intent: s.as.Intent, Log: log})
	return s
}

func (s *stack) browser() *driver {
	if s.driver == nil {
		s.driver = startDriver(s.t)
	}
	return s.driver
}

type user struct {
	*mautrix.Client
	name, password string
}

var userSeq atomic.Int64

func (s *stack) newUser() *user {
	name := fmt.Sprintf("user%d_%d", time.Now().UnixMilli(), userSeq.Add(1))
	cli, err := mautrix.NewClient(s.hs, "", "")
	if err != nil {
		s.t.Fatal(err)
	}
	resp, err := cli.RegisterDummy(context.Background(), &mautrix.ReqRegister[any]{Username: name, Password: "correct horse " + name})
	if err != nil {
		s.t.Fatal(err)
	}
	cli.UserID, cli.AccessToken, cli.DeviceID = resp.UserID, resp.AccessToken, resp.DeviceID
	return &user{cli, name, "correct horse " + name}
}

// room makes a call room the way pkg/connector does.
func (s *stack) room(u *user) callmedia.RingRequest {
	s.t.Helper()
	return s.roomAs(u, s.as.Intent(id.NewUserID(fmt.Sprintf("whatsapp_%d", 15550000000+userSeq.Add(1)+time.Now().UnixMilli()%1e6*100), s.server)))
}

func (s *stack) roomAs(u *user, ghost *appservice.IntentAPI) callmedia.RingRequest {
	s.t.Helper()
	ctx := context.Background()
	must := func(err error) {
		s.t.Helper()
		if err != nil {
			s.t.Fatal(err)
		}
	}
	bot := s.as.BotIntent()
	must(bot.EnsureRegistered(ctx))
	must(ghost.EnsureRegistered(ctx))
	levels := &event.PowerLevelsEventContent{Events: map[string]int{memberEventType.Type: 0, "m.rtc.member": 0}}
	invite := []id.UserID{u.UserID}
	if ghost.UserID != bot.UserID {
		invite = append(invite, ghost.UserID)
	}
	resp, err := bot.Client.CreateRoom(ctx, &mautrix.ReqCreateRoom{
		Name: "WhatsApp call with Test", Visibility: "private", Preset: "private_chat",
		CreationContent: map[string]any{"m.federate": false}, PowerLevelOverride: levels,
		Invite: invite,
	})
	must(err)
	must(ghost.EnsureJoined(ctx, resp.RoomID))
	_, err = u.JoinRoomByID(ctx, resp.RoomID)
	must(err)
	return callmedia.RingRequest{RoomID: string(resp.RoomID), ParticipantMXID: string(ghost.UserID), TargetMXID: string(u.UserID)}
}

func (s *stack) inCall(req callmedia.RingRequest, who string) bool {
	s.t.Helper()
	state, err := s.as.BotIntent().StateAsArray(context.Background(), id.RoomID(req.RoomID))
	if err != nil {
		s.t.Fatal(err)
	}
	for _, evt := range state {
		if string(evt.Sender) == who && memberIdentities(evt, time.Now()) != nil {
			return true
		}
	}
	return false
}

type driver struct {
	t   *testing.T
	in  io.Writer
	out *bufio.Reader
}

func startDriver(t *testing.T) *driver {
	cmd := exec.Command("node", "testdata/e2e/driver.mjs")
	cmd.Env = append(os.Environ(), fmt.Sprintf("MIC_HZ=%v", micHz), "PLAYWRIGHT_DIR="+env(t, "PLAYWRIGHT_DIR"))
	cmd.Stderr = os.Stderr
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { in.Close(); _ = cmd.Wait() })
	return &driver{t, in, bufio.NewReader(out)}
}

type reply struct {
	OK     bool   `json:"ok"`
	Error  string `json:"error"`
	Text   string `json:"text"`
	Tracks []struct {
		Hz, DB float64
		State  string
	} `json:"tracks"`
	Stats []struct{ Packets, Lost, Samples, Concealed, SilentConcealed float64 } `json:"stats"`
	raw   string
}

func (d *driver) try(cmd string, args map[string]any) reply {
	d.t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	args["cmd"] = cmd
	if args["name"] == nil {
		args["name"] = "a"
	}
	line, _ := json.Marshal(args)
	if _, err := d.in.Write(append(line, '\n')); err != nil {
		d.t.Fatal(err)
	}
	data, err := d.out.ReadBytes('\n')
	if err != nil {
		d.t.Fatal(err)
	}
	r := reply{raw: string(data)}
	if err = json.Unmarshal(data, &r); err != nil {
		d.t.Fatal(err)
	}
	return r
}

func (d *driver) do(cmd string, args map[string]any) reply {
	d.t.Helper()
	r := d.try(cmd, args)
	if !r.OK {
		shot := filepath.Join(os.TempDir(), "rtccall-e2e-failure.png")
		name := args["name"]
		d.try("shot", map[string]any{"name": name, "path": shot})
		d.t.Fatalf("%s: %s\n%s\nscreenshot: %s", cmd, r.Error, d.try("texts", map[string]any{"name": name}).raw, shot)
	}
	return r
}

func (d *driver) login(name string, u *user) {
	d.t.Helper()
	d.do("login", map[string]any{"name": name, "url": env(d.t, "E2E_ELEMENT"), "user": u.name, "password": u.password})
}

// play sends the bridge's tone until the leg ends.
func play(l callmedia.Leg) {
	tick := time.NewTicker(frameTime)
	defer tick.Stop()
	for n := 0; ; {
		frame := make([]float32, callmedia.FrameSamples)
		for i := range frame {
			frame[i] = float32(0.3 * math.Sin(2*math.Pi*bridgeHz*float64(n)/callmedia.SampleRate))
			n++
		}
		if l.WriteFrame(frame) != nil {
			return
		}
		select {
		case <-l.Done():
			return
		case <-tick.C:
		}
	}
}

// listen reads for a while and returns how much of the energy is at hz, and
// the level.
func listen(t *testing.T, l callmedia.Leg, d time.Duration, hz float64) (share, rms float64) {
	t.Helper()
	var pcm []float32
	start := time.Now()
	for time.Since(start) < d {
		f, err := l.ReadFrame(context.Background())
		if err != nil {
			t.Fatalf("ReadFrame: %v (%s)", err, l.EndReason())
		}
		pcm = append(pcm, f...)
	}
	if got, want := float64(len(pcm))/callmedia.SampleRate, d.Seconds(); math.Abs(got-want) > 0.15 {
		t.Errorf("read %.2f s of audio in %.2f s", got, want)
	}
	return toneShare(pcm, hz)
}

// answer rings the user in Element Web and has them join.
func (s *stack) answer(req callmedia.RingRequest, name string) (callmedia.Leg, time.Duration) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	k, err := s.client.Ring(ctx, req)
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = k.Cancel(context.Background()) })
	d := s.browser()
	r := d.do("waitRing", map[string]any{"name": name})
	s.t.Logf("Element shows: %s", r.Text)
	start := time.Now()
	d.do("click", map[string]any{"name": name, "text": "^(join|accept|answer)"})
	l, err := k.WaitAnswered(ctx)
	if err != nil {
		d.try("shot", map[string]any{"name": name, "path": filepath.Join(os.TempDir(), "rtccall-e2e-failure.png")})
		s.t.Fatalf("WaitAnswered: %v\n%s", err, d.try("texts", map[string]any{"name": name}).raw)
	}
	return l, time.Since(start)
}

func (s *stack) checkAudio(l callmedia.Leg, name string) {
	s.t.Helper()
	share, rms := listen(s.t, l, 3*time.Second, micHz)
	s.t.Logf("from Element: %.1f%% of energy at %.0f Hz, rms %.3f", share*100, micHz, rms)
	if share < 0.9 || rms < 0.02 {
		s.t.Errorf("did not hear the browser's microphone")
	}
	r := s.browser().do("audio", map[string]any{"name": name})
	s.t.Logf("in Element: %s", r.raw)
	ok := false
	for _, tr := range r.Tracks {
		ok = ok || math.Abs(tr.Hz-bridgeHz) < 10 && tr.DB > -50
	}
	if !ok {
		s.t.Errorf("Element did not hear the bridge")
	}
}

func TestE2EAnswerAndHangup(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	// Without this Element Web announces a group call.
	if err := u.SetAccountData(context.Background(), "m.direct", map[string]any{req.ParticipantMXID: []string{req.RoomID}}); err != nil {
		t.Fatal(err)
	}
	l, took := s.answer(req, "a")
	t.Logf("answered %.1f s after the click", took.Seconds())
	go play(l)
	time.Sleep(time.Second)
	s.checkAudio(l, "a")
	s.browser().do("shot", map[string]any{"path": filepath.Join(os.TempDir(), "rtccall-e2e-call.png")})
	if err := l.Hangup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.inCall(req, req.ParticipantMXID) {
		t.Error("the ghost's membership survived the hangup")
	}
	if _, err := l.ReadFrame(context.Background()); err != io.EOF {
		t.Errorf("ReadFrame after hangup: %v", err)
	}
}

// The mixed audio of a group call is published by the bridge bot.
func TestE2EBot(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.roomAs(u, s.as.BotIntent())
	l, _ := s.answer(req, "a")
	go play(l)
	s.checkAudio(l, "a")
	if err := l.Hangup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.inCall(req, req.ParticipantMXID) {
		t.Error("the bot's membership survived the hangup")
	}
}

func waitDone(t *testing.T, l callmedia.Leg, within time.Duration, reason string) {
	t.Helper()
	start := time.Now()
	select {
	case <-l.Done():
		t.Logf("ended after %.1f s: %s", time.Since(start).Seconds(), l.EndReason())
		if l.EndReason() != reason {
			t.Errorf("reason is %s, want %s", l.EndReason(), reason)
		}
	case <-time.After(within):
		t.Fatalf("still up after %s", within)
	}
}

func (s *stack) waitLeft(req callmedia.RingRequest, within time.Duration) time.Duration {
	s.t.Helper()
	start := time.Now()
	for s.inCall(req, req.ParticipantMXID) {
		if time.Since(start) > within {
			s.t.Fatalf("the ghost is still in the call after %s", within)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return time.Since(start)
}

func TestE2EDecline(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	k, err := s.client.Ring(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	s.browser().do("waitRing", nil)
	s.browser().do("click", map[string]any{"text": "^decline"})
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err = k.WaitAnswered(ctx); err != ErrDeclined {
		t.Fatalf("WaitAnswered: %v", err)
	}
	t.Logf("noticed the decline after %.1f s", time.Since(start).Seconds())
	s.waitLeft(req, 5*time.Second)
	if err = k.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestE2ECancelStopsRinging(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	ctx, cancel := context.WithCancel(context.Background())
	k, err := s.client.Ring(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	cancel() // must not end the call
	s.browser().do("waitRing", nil)
	short, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if _, err = k.WaitAnswered(short); err != context.DeadlineExceeded {
		t.Fatalf("WaitAnswered: %v", err)
	}
	if !s.inCall(req, req.ParticipantMXID) {
		t.Fatal("the end of a context ended the call")
	}
	if err = k.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.inCall(req, req.ParticipantMXID) {
		t.Error("the membership survived Cancel")
	}
	s.browser().do("ringGone", map[string]any{"timeout": 5000})
}

func TestE2EUserLeaves(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	l, _ := s.answer(req, "a")
	time.Sleep(2 * time.Second)
	t.Log(s.browser().do("texts", nil).raw)
	s.browser().do("click", map[string]any{"frame": true, "text": "end call|leave|hang"})
	waitDone(t, l, 5*time.Second, reasonRemoteLeft)
	s.waitLeft(req, 5*time.Second)
}

func TestE2EBrowserDies(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	l, _ := s.answer(req, "a")
	time.Sleep(2 * time.Second)
	s.browser().do("close", nil)
	waitDone(t, l, 40*time.Second, reasonRemoteLeft)
}

// A user who joins muted sends no audio, but has answered.
func TestE2EMutedAnswer(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	s.browser().do("noMic", nil)
	l, took := s.answer(req, "a")
	t.Logf("answered %.1f s after the click", took.Seconds())
	if _, rms := listen(t, l, time.Second, micHz); rms > 0.001 {
		t.Errorf("heard something: rms %f", rms)
	}
	t.Log(s.browser().do("texts", nil).raw)
}

func TestE2ETwoDevices(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	d := s.browser()
	d.login("a", u)
	d.login("b", u)
	req := s.room(u)
	l, _ := s.answer(req, "a")
	d.do("ringGone", map[string]any{"name": "b"}) // answered elsewhere
	go play(l)
	d.do("openRoom", map[string]any{"name": "b", "room": req.RoomID})
	d.do("click", map[string]any{"name": "b", "text": "^join$"})
	d.do("click", map[string]any{"name": "b", "frame": true, "text": "join call"}) // the lobby
	time.Sleep(6 * time.Second)
	s.checkAudio(l, "a")
	s.checkAudio(l, "b")
	d.do("click", map[string]any{"name": "a", "frame": true, "text": "end call|leave|hang"})
	select {
	case <-l.Done():
		t.Fatalf("ended with a device left: %s", l.EndReason())
	case <-time.After(5 * time.Second):
	}
	s.checkAudio(l, "b")
	d.do("click", map[string]any{"name": "b", "frame": true, "text": "end call|leave|hang"})
	waitDone(t, l, 5*time.Second, reasonRemoteLeft)
}

func killSFU(t *testing.T) { signalSFU(t, "-9") }

func signalSFU(t *testing.T, signal string) {
	pid, err := os.ReadFile(env(t, "E2E_SFU_PIDFILE"))
	if err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("kill", signal, string(bytes.TrimSpace(pid))).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
}

// The stack restarts LiveKit after a second. Element Call may or may not
// reconnect by itself, depending on who is first.
func TestE2ESFURestart(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	l, _ := s.answer(req, "a")
	go play(l)
	s.checkAudio(l, "a")
	start := time.Now()
	killSFU(t)
	clicked := false
	for good := 0; good < 2; {
		if time.Since(start) > 60*time.Second {
			t.Fatal("no audio from Element a minute after the restart")
		}
		if share, rms := listen(t, l, time.Second, micHz); share > 0.9 && rms > 0.02 {
			good++
			continue
		}
		good = 0
		if !clicked && time.Since(start) > 8*time.Second {
			clicked = true
			t.Logf("Element did not reconnect by itself: %s", s.browser().do("texts", nil).raw)
			s.browser().do("click", map[string]any{"frame": true, "text": "reconnect"})
		}
	}
	t.Logf("audio from Element was back within %.0f s, clicked reconnect: %v", time.Since(start).Seconds(), clicked)
	time.Sleep(3 * time.Second)
	s.checkAudio(l, "a")
}

// A stalled SFU stands in for a network that comes back.
func TestE2ENetworkStall(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	l, _ := s.answer(req, "a")
	go play(l)
	s.checkAudio(l, "a")
	signalSFU(t, "-STOP")
	time.Sleep(6 * time.Second)
	signalSFU(t, "-CONT")
	time.Sleep(6 * time.Second)
	s.checkAudio(l, "a")
}

// A crash is a call whose goroutines all stop without cleaning up.
func TestE2ECrash(t *testing.T) {
	s := newStack(t)
	u := s.newUser()
	s.browser().login("a", u)
	req := s.room(u)
	if _, err := s.client.Ring(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	s.browser().do("waitRing", nil)
	k := s.client.calls[callKey{id.RoomID(req.RoomID), id.UserID(req.ParticipantMXID)}]
	time.Sleep(2 * defaultTimings.leaveRestart)
	k.stop()
	t.Logf("the homeserver cleared the membership after %.0f s", s.waitLeft(req, leaveDelay+5*time.Second).Seconds())
	s.browser().do("ringGone", map[string]any{"timeout": 5000})

	// And at startup, without waiting for that.
	req = s.room(u)
	k2, err := s.client.Ring(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.client.ClearStale(context.Background(), req.RoomID, req.ParticipantMXID); err == nil {
		t.Error("ClearStale worked on a live call")
	}
	k2.(ringing).k.stop()
	fresh := New(Config{Intent: s.as.Intent, Log: zerolog.Nop()})
	if err = fresh.ClearStale(context.Background(), req.RoomID, req.ParticipantMXID); err != nil {
		t.Fatal(err)
	}
	if s.inCall(req, req.ParticipantMXID) {
		t.Error("ClearStale left the membership")
	}
}
