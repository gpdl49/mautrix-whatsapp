package connector

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func mustCall(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func receiveCall[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for call event")
		var zero T
		return zero
	}
}

func testCallStore(t *testing.T) *callBridgeStore {
	t.Helper()
	ctx := t.Context()
	raw, err := dbutil.NewWithDialect("file:"+filepath.Join(t.TempDir(), "calls.db")+"?_txlock=immediate", "sqlite3-fk-wal")
	mustCall(t, err)
	t.Cleanup(func() { raw.Close() })
	db := raw.Child(callBridgeVersion, callBridgeUpgrades, nil)
	_, err = db.Exec(ctx, "CREATE TABLE user_login (bridge_id TEXT, id TEXT, PRIMARY KEY (bridge_id,id))")
	mustCall(t, err)
	_, err = db.Exec(ctx, "INSERT INTO user_login VALUES ('wa','one'),('wa','two')")
	mustCall(t, err)
	mustCall(t, db.Upgrade(ctx))
	return &callBridgeStore{db, "wa"}
}

type fakeCallLeg struct {
	input, output chan []float32
	done          chan struct{}
	read          chan struct{}
	once          sync.Once
	hung          atomic.Int32
	hangupFails   atomic.Bool
}

func fakeLeg() *fakeCallLeg {
	return &fakeCallLeg{input: make(chan []float32, 1), output: make(chan []float32, 1), done: make(chan struct{}), read: make(chan struct{})}
}
func (l *fakeCallLeg) ID() string            { return "leg" }
func (l *fakeCallLeg) Done() <-chan struct{} { return l.done }
func (l *fakeCallLeg) EndReason() string     { return "ended" }
func (l *fakeCallLeg) Hangup(ctx context.Context) error {
	l.hung.Add(1)
	if l.hangupFails.Load() {
		return errors.New("terminate not acknowledged")
	}
	return ctx.Err()
}
func (l *fakeCallLeg) ReadFrame(ctx context.Context) ([]float32, error) {
	l.once.Do(func() { close(l.read) })
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case frame := <-l.input:
		return frame, nil
	}
}
func (l *fakeCallLeg) WriteFrame(frame []float32) error {
	select {
	case l.output <- append([]float32(nil), frame...):
		return nil
	default:
		return io.ErrShortWrite
	}
}

// One fake for each of the three ringing handles.
type fakeRinging struct {
	key, peer, reason      string
	leg                    *fakeCallLeg
	ended, waiting, answer chan struct{}
	cancelled, accepted    atomic.Int32
	fail, late             bool
}

func newRinging(key string) *fakeRinging {
	return &fakeRinging{key: key, peer: "one", leg: fakeLeg(), ended: make(chan struct{}), waiting: make(chan struct{}), answer: make(chan struct{})}
}
func (f *fakeRinging) ID() string                       { return f.key }
func (f *fakeRinging) PeerJID() string                  { return f.peer }
func (f *fakeRinging) RecoveryData() []byte             { return []byte("recovery-" + f.key) }
func (f *fakeRinging) IsVideo() bool                    { return true }
func (f *fakeRinging) Ended() <-chan struct{}           { return f.ended }
func (f *fakeRinging) EndReason() string                { return f.reason }
func (f *fakeRinging) Cancel(ctx context.Context) error { f.cancelled.Add(1); return ctx.Err() }
func (f *fakeRinging) Reject(ctx context.Context) error { return f.Cancel(ctx) }
func (f *fakeRinging) Answer(ctx context.Context) (callmedia.Leg, error) {
	f.accepted.Add(1)
	return f.WaitAnswered(ctx)
}
func (f *fakeRinging) WaitAnswered(ctx context.Context) (callmedia.Leg, error) {
	close(f.waiting)
	select {
	case <-ctx.Done():
		if f.late {
			return f.leg, nil
		}
		return nil, ctx.Err()
	case <-f.answer:
		if f.fail {
			return nil, errors.New("failed to connect")
		}
		return f.leg, nil
	}
}

type fakeCalls struct {
	r                         *callBridgeRun
	matrix, wa                *fakeRinging
	incoming                  func(callmedia.IncomingCall)
	rings                     chan callmedia.RingRequest
	placed, notices, stale    chan string
	closed, removed, fallback atomic.Int32
}

func (f *fakeCalls) OnIncoming(fn func(callmedia.IncomingCall)) { f.incoming = fn }
func (f *fakeCalls) Place(_ context.Context, peer string) (callmedia.OutgoingCall, error) {
	f.placed <- peer
	return f.wa, nil
}
func (f *fakeCalls) Close() { f.closed.Add(1) }
func (f *fakeCalls) EndStale(_ context.Context, data []byte) error {
	f.stale <- string(data)
	return nil
}
func (f *fakeCalls) Ring(_ context.Context, req callmedia.RingRequest) (callmedia.MatrixCall, error) {
	f.rings <- req
	return f.matrix, nil
}

func testCalls(t *testing.T, s *callBridgeStore, login networkid.UserLoginID) *fakeCalls {
	t.Helper()
	mustCall(t, s.opt(t.Context(), login, true))
	f := &fakeCalls{matrix: newRinging("matrix"), wa: newRinging("wa"), rings: make(chan callmedia.RingRequest, 2), placed: make(chan string, 2), notices: make(chan string, 4), stale: make(chan string, 4)}
	ctx, stop := context.WithCancel(t.Context())
	f.r = &callBridgeRun{
		ctx: ctx, stop: stop, login: login, store: s, wa: f, mx: f, log: zerolog.Nop(),
		cfg: CallBridgeConfig{Enabled: true, RingTimeout: 2 * time.Second, CleanupRetryInterval: time.Millisecond},
		open: func(ctx context.Context, peer string) (callmedia.RingRequest, error) {
			req := callmedia.RingRequest{RoomID: "!" + string(login), ParticipantMXID: "@ghost-" + peer, TargetMXID: "@owner"}
			return req, s.addRoom(ctx, req)
		},
		remove: func(ctx context.Context, req callmedia.RingRequest) error {
			f.removed.Add(1)
			return s.dropRoom(ctx, req.RoomID)
		},
		notice:   func(_, _, body string) { f.notices <- body },
		fallback: func(context.Context, callmedia.IncomingCall) { f.fallback.Add(1) },
	}
	t.Cleanup(func() { stop(); f.r.workers.Wait() })
	return f
}

func (f *fakeCalls) checkFinished(t *testing.T) string {
	t.Helper()
	notice := receiveCall(t, f.notices)
	f.r.workers.Wait()
	if f.removed.Load() != 1 {
		t.Fatal("room not removed exactly once")
	}
	rows, err := f.r.store.pending(t.Context(), f.r.login)
	mustCall(t, err)
	if len(rows) != 0 {
		t.Fatal("left stale WhatsApp call")
	}
	return notice
}

func TestCallBridgeIncomingEndsDuringJoin(t *testing.T) {
	for _, reason := range []string{"cancelled", "accepted_elsewhere"} {
		t.Run(reason, func(t *testing.T) {
			f := testCalls(t, testCallStore(t), "one")
			f.wa.reason = reason
			f.matrix.late = true
			f.r.start("peer", f.wa)
			receiveCall(t, f.matrix.waiting)
			close(f.wa.ended)
			body := f.checkFinished(t)
			if f.wa.accepted.Load() != 0 || f.wa.cancelled.Load() != 0 || f.matrix.leg.hung.Load() != 1 || f.fallback.Load() != 0 {
				t.Fatal("late answer leaked or affected phone call")
			}
			if strings.Contains(body, "another device") != (reason == "accepted_elsewhere") {
				t.Fatal(body)
			}
		})
	}
}

func TestCallBridgeTeardown(t *testing.T) {
	grace := callReconnectGrace
	callReconnectGrace = 200 * time.Millisecond
	t.Cleanup(func() { callReconnectGrace = grace })
	for _, end := range []string{"both", "disconnect", "reconnect", "logout", "shutdown", "off", "audio error", "whatsapp", "matrix"} {
		t.Run(end, func(t *testing.T) {
			f := testCalls(t, testCallStore(t), "one")
			wa := &WhatsAppClient{Main: &WhatsAppConnector{callDB: f.r.store}}
			wa.calls.active.Store(f.r)
			f.r.start("peer", f.wa)
			receiveCall(t, f.matrix.waiting)
			if f.wa.accepted.Load() != 0 {
				t.Fatal("answered before Matrix media")
			}
			close(f.matrix.answer)
			close(f.wa.answer)
			a, b := f.matrix.leg, f.wa.leg
			receiveCall(t, a.read)
			receiveCall(t, b.read)
			switch end {
			case "both":
				var wg sync.WaitGroup
				wg.Go(func() { close(a.done) })
				wg.Go(func() { close(b.done) })
				wg.Wait()
			case "disconnect":
				wa.callsConnected(false)
				time.Sleep(callReconnectGrace / 2)
				if a.hung.Load() != 0 || b.hung.Load() != 0 {
					t.Fatal("ended within the reconnect grace")
				}
			case "reconnect": // a transient drop keeps the call
				wa.callsConnected(false)
				time.Sleep(callReconnectGrace / 4)
				wa.callsConnected(true)
				time.Sleep(2 * callReconnectGrace)
				if a.hung.Load() != 0 || b.hung.Load() != 0 {
					t.Fatal("transient disconnect ended the call")
				}
				close(b.done)
			case "logout":
				wa.disconnectCalls()
			case "shutdown":
				f.r.stop()
			case "off":
				wa.detachCalls()
			case "audio error":
				a.input <- nil
			case "whatsapp":
				close(b.done)
			case "matrix":
				close(a.done)
			}
			if body := f.checkFinished(t); !strings.Contains(body, "ended (") {
				t.Fatal(body)
			}
			if a.hung.Load() != 1 || b.hung.Load() != 1 || f.wa.cancelled.Load() != 0 || f.fallback.Load() != 0 {
				t.Fatal("incomplete teardown")
			}
			if (end == "logout" || end == "off") && (f.closed.Load() != 1 || wa.calls.active.Load() != nil) {
				t.Fatal("hooks still active")
			}
		})
	}
}

func TestCallBridgeFailedAnswerAndBusy(t *testing.T) {
	f := testCalls(t, testCallStore(t), "one")
	f.wa.fail = true
	f.r.start("peer", f.wa)
	close(f.matrix.answer)
	receiveCall(t, f.wa.waiting)
	second := newRinging("second")
	if f.r.start("second", second) || f.r.start("out", nil) {
		t.Fatal("accepted a second call")
	}
	if body := receiveCall(t, f.notices); !strings.Contains(body, "busy") || second.cancelled.Load() != 1 {
		t.Fatal(body)
	}
	close(f.wa.answer)
	if body := f.checkFinished(t); !strings.Contains(body, "Missed") || f.matrix.leg.hung.Load() != 1 || f.wa.cancelled.Load() != 1 || f.fallback.Load() != 0 {
		t.Fatal(body)
	}
}

func TestCallBridgeTimeoutAndCancel(t *testing.T) {
	for _, phase := range []string{"matrix", "whatsapp", "user left"} {
		t.Run(phase, func(t *testing.T) {
			f := testCalls(t, testCallStore(t), "one")
			f.r.cfg.RingTimeout = 100 * time.Millisecond
			if phase == "matrix" {
				f.r.start("peer", f.wa)
				f.checkFinished(t)
				if f.matrix.cancelled.Load() != 1 || f.wa.cancelled.Load() != 1 || f.fallback.Load() != 0 {
					t.Fatal("incorrect timeout cleanup")
				}
			} else {
				f.r.start("peer", nil)
				close(f.matrix.answer)
				receiveCall(t, f.wa.waiting)
				if phase == "user left" {
					close(f.matrix.leg.done)
				}
				f.checkFinished(t)
				if f.wa.cancelled.Load() != 1 || f.matrix.leg.hung.Load() != 1 {
					t.Fatal("outgoing ring leaked")
				}
			}
		})
	}
}

func TestCallBridgeTwoLoginsAndAudio(t *testing.T) {
	s := testCallStore(t)
	a, b := testCalls(t, s, "one"), testCalls(t, s, "two")
	a.r.start("two", nil)
	ar := receiveCall(t, a.rings)
	if len(a.placed) != 0 {
		t.Fatal("dialled before Matrix answered")
	}
	close(a.matrix.answer)
	if receiveCall(t, a.placed) != "two" {
		t.Fatal("wrong target")
	}
	b.r.start("one", b.wa)
	br := receiveCall(t, b.rings)
	if ar.RoomID == br.RoomID || ar.TargetMXID != br.TargetMXID || ar.ParticipantMXID == br.ParticipantMXID {
		t.Fatal("incorrect room isolation")
	}
	close(b.matrix.answer)
	for _, f := range []*fakeCalls{a, b} {
		receiveCall(t, f.wa.waiting)
		rows, err := s.pending(t.Context(), f.r.login)
		mustCall(t, err)
		if len(rows) != 1 || !bytes.Equal(rows[0].data, f.wa.RecoveryData()) {
			t.Fatal("missing recovery record")
		}
		close(f.wa.answer)
		receiveCall(t, f.matrix.leg.read)
	}
	// Past both configured cleanup intervals, both calls still carry distinct audio.
	time.Sleep(10 * a.r.cfg.CleanupRetryInterval)
	for i, f := range []*fakeCalls{a, b} {
		x, y := make([]float32, callmedia.FrameSamples), make([]float32, callmedia.FrameSamples)
		x[0], y[0] = float32(i+1)/3, -float32(i+1)/3
		f.matrix.leg.input <- x
		f.wa.leg.input <- y
		if receiveCall(t, f.wa.leg.output)[0] != x[0] || receiveCall(t, f.matrix.leg.output)[0] != y[0] {
			t.Fatal("crossed audio")
		}
		close(f.wa.leg.done)
		f.checkFinished(t)
	}
	rooms, err := s.rooms(t.Context())
	mustCall(t, err)
	if len(rooms) != 0 {
		t.Fatal("rooms leaked")
	}
}
