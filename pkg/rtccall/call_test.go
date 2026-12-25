package rtccall

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const (
	testRoom   = "!room"
	testGhost  = "@whatsapp_15550001:example.org"
	testTarget = "@me:example.org"
)

// fakeHS is just enough of a homeserver and an authoriser.
type fakeHS struct {
	*httptest.Server
	mu       sync.Mutex
	state    map[string]map[string]any // state key -> event
	sent     []string                  // what happened, in order
	ring     map[string]any
	decline  bool
	fail     map[string]int // action -> HTTP status
	restarts int
	first    json.RawMessage // first membership
}

func newFakeHS(t *testing.T) *fakeHS {
	h := &fakeHS{state: map[string]map[string]any{}, fail: map[string]int{}}
	h.Server = httptest.NewServer(http.HandlerFunc(h.serve))
	t.Cleanup(h.Close)
	return h
}

func (h *fakeHS) serve(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	path, _ := url.PathUnescape(r.URL.Path)
	reply := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	do := func(action string) bool {
		h.sent = append(h.sent, action)
		if code := h.fail[action]; code != 0 {
			w.WriteHeader(code)
			reply(map[string]string{"errcode": "M_UNKNOWN", "error": "no: " + testGhost})
			return false
		}
		return true
	}
	switch {
	case strings.HasSuffix(path, "/rtc/transports"):
		if do("transports") {
			reply(map[string]any{"transports": []any{
				map[string]string{"type": "livekit", "url": "wss://sfu", "livekit_service_url": h.URL + "/auth"},
				map[string]string{"type": "m.livekit", "url": "wss://sfu"},
			}})
		}
	case strings.HasSuffix(path, "/openid/request_token"):
		reply(map[string]any{"access_token": "secret", "token_type": "Bearer", "matrix_server_name": "example.org", "expires_in": 3600})
	case path == "/auth/sfu/get":
		if do("token") {
			reply(map[string]string{"url": "wss://sfu", "jwt": "jwt"})
		}
	case strings.HasSuffix(path, "/get_token"):
		if do("cs_token") {
			reply(map[string]string{"jwt": "jwt"})
		}
	case strings.Contains(path, "/state/"+memberEventType.Type+"/"):
		key := path[strings.LastIndex(path, "/")+1:]
		if r.URL.Query().Get("org.matrix.msc4140.delay") != "" {
			if do("delay") {
				reply(map[string]string{"delay_id": "d"})
			}
			return
		}
		action := "join"
		if string(bytes.TrimSpace(body)) == "{}" {
			action = "leave"
		} else if h.first == nil {
			h.first = body
		}
		if do(action) {
			h.set(r.URL.Query().Get("user_id"), key, body)
			reply(map[string]string{"event_id": "$member"})
		}
	case strings.HasSuffix(path, "/state"):
		events := []any{}
		for _, evt := range h.state {
			events = append(events, evt)
		}
		reply(events)
	case strings.Contains(path, "/send/"+notificationEventType.Type):
		if do("ring") {
			_ = json.Unmarshal(body, &h.ring)
			reply(map[string]string{"event_id": "$ring"})
		}
	case strings.Contains(path, "/relations/$ring"):
		chunk := []any{}
		if h.decline {
			chunk = append(chunk, map[string]any{"type": "org.matrix.msc4310.rtc.decline", "sender": testTarget, "event_id": "$no", "content": map[string]any{}})
		}
		chunk = append(chunk, map[string]any{"type": "org.matrix.msc4310.rtc.decline", "sender": "@other:example.org", "event_id": "$x", "content": map[string]any{}})
		reply(map[string]any{"chunk": chunk})
	case strings.Contains(path, "/delayed_events/"):
		var req struct{ Action string }
		_ = json.Unmarshal(body, &req)
		if req.Action == "restart" {
			h.restarts++
			if code := h.fail["restart"]; code != 0 {
				w.WriteHeader(code)
				reply(map[string]string{"errcode": "M_NOT_FOUND", "error": "gone"})
				return
			}
		} else {
			h.sent = append(h.sent, req.Action)
		}
		reply(struct{}{})
	default: // registration, joins and so on
		reply(map[string]string{"room_id": testRoom, "user_id": testGhost})
	}
}

func (h *fakeHS) set(sender, key string, content json.RawMessage) {
	h.state[key] = map[string]any{
		"type": memberEventType.Type, "sender": sender, "state_key": key, "event_id": "$e",
		"origin_server_ts": time.Now().UnixMilli(), "content": content,
	}
}

func (h *fakeHS) join(user, device string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	// As Element Web 1.12.38 sends it.
	h.set(user, "_"+user+"_"+device+"_m.call", json.RawMessage(fmt.Sprintf(`{"application":"m.call","call_id":"","device_id":%q,
		"expires":14400000,"foci_preferred":[{"type":"livekit","url":"wss://sfu"}],"focus_active":{"focus_selection":"multi_sfu","type":"livekit"},
		"m.call.intent":"audio","membershipID":%q,"scope":"m.room"}`, device, user+":"+device)))
}

func (h *fakeHS) leave(user, device string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.set(user, "_"+user+"_"+device+"_m.call", json.RawMessage(`{}`))
}

func (h *fakeHS) log() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Join(h.sent, " ")
}

type fakeSFU struct {
	mu     sync.Mutex
	people map[string]bool // identity -> media works
	down   time.Time
	lost   bool
	reason livekit.DisconnectReason
	closed bool
	wake   func()
}

func (f *fakeSFU) present(identities map[string]bool) (map[string]bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	here, working := map[string]bool{}, false
	for who, ok := range f.people {
		if identities[who] {
			here[who], working = true, working || ok
		}
	}
	return here, working
}
func (f *fakeSFU) status() (time.Time, bool, livekit.DisconnectReason) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.down, f.lost, f.reason
}
func (f *fakeSFU) send([]byte) {}
func (f *fakeSFU) close()      { f.mu.Lock(); f.closed = true; f.mu.Unlock() }
func (f *fakeSFU) set(who string, media bool) {
	f.mu.Lock()
	f.people[who] = media
	f.mu.Unlock()
	f.wake()
}
func (f *fakeSFU) drop(who string) { f.mu.Lock(); delete(f.people, who); f.mu.Unlock(); f.wake() }
func (f *fakeSFU) lose(reason livekit.DisconnectReason) {
	f.mu.Lock()
	f.down, f.lost, f.reason = time.Now(), true, reason
	f.mu.Unlock()
	f.wake()
}

type rig struct {
	t    *testing.T
	hs   *fakeHS
	c    *Client
	mu   sync.Mutex
	sfus []*fakeSFU
	fail error // for the next connections
	logs *bytes.Buffer
}

func newRig(t *testing.T) *rig {
	r := &rig{t: t, hs: newFakeHS(t), logs: &bytes.Buffer{}}
	as, err := appservice.CreateFull(appservice.CreateOpts{
		Registration:     &appservice.Registration{ID: "t", AppToken: "as", ServerToken: "hs", SenderLocalpart: "bot"},
		HomeserverDomain: "example.org", HomeserverURL: r.hs.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	as.Log = zerolog.Nop()
	as.DefaultHTTPRetries = 0
	r.c = New(Config{Intent: as.Intent, Log: zerolog.New(zerolog.SyncWriter(r.logs)).Level(zerolog.InfoLevel)})
	r.c.t = timings{
		leaveRestart: 50 * time.Millisecond, ringPoll: 20 * time.Millisecond, callPoll: 20 * time.Millisecond, minPoll: time.Millisecond,
		mediaGrace: 300 * time.Millisecond, memberGrace: 200 * time.Millisecond, sfuResume: 200 * time.Millisecond, sfuGiveUp: time.Second,
		sfuLateJoin: time.Second,
	}
	r.c.connect = func(_, _ context.Context, _ zerolog.Logger, _ sfuToken, _ *receiver, wake func()) (mediaConn, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.fail != nil {
			return nil, r.fail
		}
		f := &fakeSFU{people: map[string]bool{}, wake: wake}
		r.sfus = append(r.sfus, f)
		return f, nil
	}
	// Nothing at info level or above may identify anyone.
	t.Cleanup(func() {
		if out := r.logs.String(); strings.Contains(out, "1555") || strings.Contains(out, "secret") || strings.Contains(out, "jwt") {
			t.Errorf("private data in the log: %s", out)
		}
	})
	return r
}

func (r *rig) sfu() *fakeSFU {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sfus[len(r.sfus)-1]
}

func (r *rig) ring() callmedia.MatrixCall {
	r.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	k, err := r.c.Ring(ctx, callmedia.RingRequest{RoomID: testRoom, ParticipantMXID: testGhost, TargetMXID: testTarget})
	cancel() // bounds the setup only
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { _ = k.Cancel(context.Background()) })
	return k
}

func wait(k callmedia.MatrixCall, d time.Duration) (callmedia.Leg, error) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return k.WaitAnswered(ctx)
}

const phone = testTarget + ":PHONE" // the identity from the older token endpoint

var laptop = hashedIdentity(testTarget, testTarget+":LAPTOP") // and from the newer

func (r *rig) answered() callmedia.Leg {
	r.t.Helper()
	k := r.ring()
	r.hs.join(testTarget, "PHONE")
	r.sfu().set(phone, true)
	l, err := wait(k, time.Second)
	if err != nil {
		r.t.Fatal(err)
	}
	return l
}

func (r *rig) ends(l callmedia.Leg, reason string) time.Duration {
	r.t.Helper()
	start := time.Now()
	select {
	case <-l.Done():
	case <-time.After(3 * time.Second):
		r.t.Fatal("the call did not end")
	}
	took := time.Since(start)
	if l.EndReason() != reason {
		r.t.Errorf("ended with %s, want %s", l.EndReason(), reason)
	}
	if err := l.Hangup(context.Background()); err != nil {
		r.t.Error(err)
	}
	if !strings.HasSuffix(r.hs.log(), "leave cancel") {
		r.t.Errorf("did not leave: %s", r.hs.log())
	}
	if !r.sfu().closed {
		r.t.Error("the SFU connection is still open")
	}
	if _, err := l.ReadFrame(context.Background()); err != io.EOF {
		r.t.Errorf("ReadFrame: %v", err)
	}
	if l.WriteFrame(make([]float32, callmedia.FrameSamples)) == nil {
		r.t.Error("WriteFrame worked after the end")
	}
	return took
}

func stays(t *testing.T, l callmedia.Leg, d time.Duration) {
	t.Helper()
	select {
	case <-l.Done():
		t.Fatalf("ended: %s", l.EndReason())
	case <-time.After(d):
	}
}

func TestRingOrderAndContent(t *testing.T) {
	r := newRig(t)
	k := r.ring()
	if got := r.hs.log(); got != "transports token delay join ring" {
		t.Errorf("order: %s", got)
	}
	var member map[string]any
	_ = json.Unmarshal(r.hs.first, &member)
	if _, ok := member["created_ts"]; ok {
		t.Error("the first membership has a created_ts, Element would take it for the start")
	}
	if member["expires"] != float64(memberExpiry.Milliseconds()) || member["call_id"] != "" || member["membershipID"] != testGhost+":"+deviceID {
		t.Errorf("membership: %v", member)
	}
	if focus := member["foci_preferred"].([]any)[0].(map[string]any); focus["type"] != "livekit" || focus["url"] != "wss://sfu" || focus["livekit_service_url"] != r.hs.URL+"/auth" || focus["livekit_alias"] != testRoom {
		t.Errorf("focus: %v", focus)
	}
	if mentions := r.hs.ring["m.mentions"].(map[string]any)["user_ids"].([]any); len(mentions) != 1 || mentions[0] != testTarget {
		t.Errorf("mentions: %v", mentions)
	}
	if rel := r.hs.ring["m.relates_to"].(map[string]any); rel["event_id"] != "$member" || rel["rel_type"] != "m.reference" || r.hs.ring["notification_type"] != "ring" {
		t.Errorf("ring: %v", r.hs.ring)
	}
	if _, err := r.c.Ring(context.Background(), callmedia.RingRequest{RoomID: testRoom, ParticipantMXID: testGhost, TargetMXID: testTarget}); err == nil {
		t.Error("the same ghost joined twice")
	}
	if err := k.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := wait(k, time.Second); !errors.Is(err, ErrEnded) {
		t.Errorf("WaitAnswered after Cancel: %v", err)
	}
	r.ring() // the room is free again
}

func TestFailedSetupLeavesNothing(t *testing.T) {
	for action, want := range map[string]string{
		"transports": "transports",
		"token":      "transports token",
		"join":       "transports token delay join leave cancel",
		"ring":       "transports token delay join ring leave cancel",
	} {
		t.Run(action, func(t *testing.T) {
			r := newRig(t)
			r.hs.fail[action] = 400
			_, err := r.c.Ring(context.Background(), callmedia.RingRequest{RoomID: testRoom, ParticipantMXID: testGhost, TargetMXID: testTarget})
			if err == nil {
				t.Fatal("no error")
			}
			if strings.Contains(err.Error(), "1555") {
				t.Errorf("the error names the ghost: %v", err)
			}
			if got := r.hs.log(); got != want {
				t.Errorf("did %q, want %q", got, want)
			}
			if len(r.sfus) > 0 && !r.sfu().closed {
				t.Error("still connected to the SFU")
			}
			if len(r.c.calls) != 0 {
				t.Error("the call was not forgotten")
			}
		})
	}
}

func TestWithoutDelayedEvents(t *testing.T) {
	r := newRig(t)
	r.hs.fail["delay"] = 400
	r.ring()
	if got := r.hs.log(); got != "transports token delay join ring" {
		t.Error(got)
	}
}

func TestDecline(t *testing.T) {
	r := newRig(t)
	k := r.ring()
	if _, err := wait(k, 100*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("somebody else's decline counted: %v", err)
	}
	r.hs.mu.Lock()
	r.hs.decline = true
	r.hs.mu.Unlock()
	if _, err := wait(k, time.Second); !errors.Is(err, ErrDeclined) {
		t.Fatal(err)
	}
}

func TestWhatCountsAsAnAnswer(t *testing.T) {
	r := newRig(t)
	k := r.ring()
	not := func(what string) {
		t.Helper()
		if _, err := wait(k, 80*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s: %v", what, err)
		}
	}
	r.hs.join("@other:example.org", "X")
	r.sfu().set("@other:example.org:X", true)
	not("another user joined")
	r.hs.join(testTarget, "LAPTOP")
	not("a membership without a media connection")
	r.sfu().set(laptop, false)
	not("a media connection that does not work yet")
	r.hs.leave(testTarget, "LAPTOP")
	time.Sleep(50 * time.Millisecond)
	r.sfu().set(laptop, true)
	not("media without a membership")
	r.hs.join(testTarget, "LAPTOP")
	if _, err := wait(k, time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestTargetLeaves(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	r.hs.leave(testTarget, "PHONE")
	r.sfu().drop(phone)
	if took := r.ends(l, reasonRemoteLeft); took > 150*time.Millisecond {
		t.Errorf("took %s", took)
	}
}

func TestSecondDevice(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	r.hs.join(testTarget, "LAPTOP")
	r.sfu().set(laptop, true)
	time.Sleep(50 * time.Millisecond)
	r.hs.leave(testTarget, "PHONE")
	r.sfu().drop(phone)
	stays(t, l, 500*time.Millisecond)
	r.hs.leave(testTarget, "LAPTOP")
	r.sfu().drop(laptop)
	r.ends(l, reasonRemoteLeft)
}

func TestTargetLosesMedia(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	r.sfu().drop(phone)
	stays(t, l, 150*time.Millisecond)
	r.sfu().set(phone, true) // back in time
	stays(t, l, 400*time.Millisecond)
	r.sfu().drop(phone)
	r.ends(l, reasonRemoteLost)
}

func TestTargetLosesMembership(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	r.hs.leave(testTarget, "PHONE")
	stays(t, l, 100*time.Millisecond)
	r.ends(l, reasonRemoteLeft)
}

func TestSFUComesBack(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	old := r.sfu()
	old.lose(livekit.DisconnectReason_UNKNOWN_REASON)
	time.Sleep(300 * time.Millisecond)
	if r.sfu() == old {
		t.Fatal("did not reconnect")
	}
	r.sfu().set(phone, true)
	stays(t, l, 500*time.Millisecond)
	r.hs.leave(testTarget, "PHONE")
	r.sfu().drop(phone)
	r.ends(l, reasonRemoteLeft)
}

func TestSFUStaysAway(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	r.mu.Lock()
	r.fail = errors.New("refused")
	r.mu.Unlock()
	r.sfu().lose(livekit.DisconnectReason_UNKNOWN_REASON)
	r.ends(l, reasonSFULost)
}

func TestRemovedFromSFU(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	r.sfu().lose(livekit.DisconnectReason_PARTICIPANT_REMOVED)
	r.ends(l, reasonSFURemoved)
}

func TestMembershipIsKeptUp(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	time.Sleep(150 * time.Millisecond)
	r.hs.mu.Lock()
	if r.hs.restarts == 0 {
		t.Error("the delayed leave was not put off")
	}
	// The homeserver sent it all the same.
	r.hs.fail["restart"] = 404
	r.hs.set(testGhost, memberStateKey(testGhost), json.RawMessage(`{}`))
	r.hs.mu.Unlock()
	time.Sleep(100 * time.Millisecond)
	r.hs.mu.Lock()
	delete(r.hs.fail, "restart")
	content := r.hs.state[memberStateKey(testGhost)]["content"].(json.RawMessage)
	r.hs.mu.Unlock()
	if !strings.Contains(string(content), "created_ts") {
		t.Errorf("the membership did not come back: %s", content)
	}
	stays(t, l, 50*time.Millisecond)
	if err := l.Hangup(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.ends(l, reasonHangup)
}

func TestClearStale(t *testing.T) {
	r := newRig(t)
	r.hs.join(testGhost, deviceID)
	r.hs.join(testTarget, "PHONE")
	if err := r.c.ClearStale(context.Background(), testRoom, testGhost); err != nil {
		t.Fatal(err)
	}
	if err := r.c.ClearStale(context.Background(), testRoom, testGhost); err != nil {
		t.Fatal(err)
	}
	if got := r.hs.log(); got != "leave" {
		t.Errorf("did %q", got)
	}
}

// The mixed audio of a group call is published by the bridge bot.
func TestRingAsBot(t *testing.T) {
	const bot = "@bot:example.org"
	r := newRig(t)
	k, err := r.c.Ring(context.Background(), callmedia.RingRequest{RoomID: testRoom, ParticipantMXID: bot, TargetMXID: testTarget})
	if err != nil {
		t.Fatal(err)
	}
	r.hs.mu.Lock()
	sender := r.hs.state[memberStateKey(bot)]["sender"]
	r.hs.mu.Unlock()
	if sender != bot {
		t.Errorf("%v joined the call", sender)
	}
	r.hs.join(testTarget, "PHONE")
	r.sfu().set(testTarget+":PHONE", true)
	l, err := wait(k, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Hangup(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.hs.join(bot, deviceID)
	if err = r.c.ClearStale(context.Background(), testRoom, bot); err != nil {
		t.Fatal(err)
	}
	if got := r.hs.log(); strings.Count(got, "leave") != 2 {
		t.Errorf("did %q", got)
	}
}

func TestTokenFallsBackToHomeserver(t *testing.T) {
	r := newRig(t)
	r.hs.fail["token"] = 404
	r.ring()
	if got := r.hs.log(); got != "transports token cs_token delay join ring" {
		t.Error(got)
	}
}

func TestAuthoriserOverride(t *testing.T) {
	r := newRig(t)
	r.c.authoriser = r.hs.URL + "/auth"
	r.ring()
	if got := r.hs.log(); got != "token delay join ring" {
		t.Error(got)
	}
	if !strings.Contains(string(r.hs.first), `"url":"wss://sfu"`) {
		t.Errorf("the membership lacks the SFU's address: %s", r.hs.first)
	}
}

func TestMemberIdentities(t *testing.T) {
	now := time.UnixMilli(10_000_000)
	for name, tc := range map[string]struct {
		content string
		live    bool
	}{
		"live":            {`{"application":"m.call","call_id":"","device_id":"D","membershipID":"M","expires":14400000}`, true},
		"default expiry":  {`{"application":"m.call","call_id":"","device_id":"D"}`, true},
		"left":            {`{}`, false},
		"expired":         {`{"application":"m.call","call_id":"","device_id":"D","expires":1000}`, false},
		"created in 1970": {`{"application":"m.call","call_id":"","device_id":"D","expires":1000,"created_ts":0}`, false},
		"renewed":         {`{"application":"m.call","call_id":"","device_id":"D","expires":9000000,"created_ts":5000000}`, true},
		"another call":    {`{"application":"m.call","call_id":"x","device_id":"D"}`, false},
		"not a call":      {`{"application":"m.whiteboard","call_id":"","device_id":"D"}`, false},
		"nonsense":        {`{"application":7}`, false},
	} {
		evt := &event.Event{Type: memberEventType, Sender: "@a:b", Timestamp: 9_000_000}
		if err := json.Unmarshal([]byte(tc.content), &evt.Content); err != nil {
			t.Fatal(err)
		}
		if got := memberIdentities(evt, now); (got != nil) != tc.live {
			t.Errorf("%s: %v", name, got)
		}
	}
}

// The expected value is what lk-jwt-service 0.11.0 put in a token.
func TestHashedIdentity(t *testing.T) {
	user := id.UserID("@whatsapp_15550001:localhost:18448")
	if got := hashedIdentity(user, membershipID(user, "WACALL")); got != "c/H83Ueu/57fO/mQmbP61SNm1PAi5a4Q+F0UobHIlMc" {
		t.Error(got)
	}
}

func TestScrub(t *testing.T) {
	secret := errors.New(`Get "https://hs/state/_@whatsapp_1555:x.org_D?access_token=abc": %40whatsapp_1555%3Ax.org eyJhbGci.eyJzdWIi.c2ln`)
	for _, err := range []error{secret, fmt.Errorf("wrapped: %w", secret), &url.Error{Op: "Get", URL: "https://hs/@whatsapp_1555:x.org", Err: io.ErrUnexpectedEOF}} {
		got := scrub(err)
		if s := got.Error(); strings.Contains(s, "1555") || strings.Contains(s, "abc") || strings.Contains(s, "eyJ") {
			t.Errorf("not scrubbed: %s", s)
		}
		if !errors.Is(got, err) {
			t.Error("lost the original")
		}
	}
}
