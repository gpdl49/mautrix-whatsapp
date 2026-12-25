//lint:file-ignore SA1019 Call signalling is only reachable through DangerousInternals.

package wacall

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mc "github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func login(t *testing.T) *client {
	t.Helper()
	wa := whatsmeow.NewClient(&store.Device{}, waLog.Noop)
	l := New(wa, zerolog.Nop()).(*client)
	l.OnIncoming(func(callmedia.IncomingCall) { t.Error("unexpected incoming call") })
	l.send = func(context.Context, waBinary.Node) error { return nil }
	return l
}

// Emulate the point where meowcaller has registered the call, immediately
// before it transmits the offer or preaccept.
func bind(t *testing.T, l *client, incoming bool) *call {
	t.Helper()
	c, err := l.reserveCall(incoming, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	peer := types.NewJID("15550001111", types.HiddenUserServer)
	peer.Device = 2
	if !c.attach(&mc.Call{}, mc.Route{ID: "same", To: peer, Creator: peer, Devices: []types.JID{peer}}) {
		t.Fatal("attach failed")
	}
	c.answer = func(context.Context) error { return nil }
	return c
}

func frame(level float32) []float32 {
	v := make([]float32, samples)
	for i := range v {
		v[i] = level
	}
	return v
}

func TestTwoLoginsMediaAndSetupLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := login(t), login(t)
		defer a.Close()
		defer b.Close()
		out, in := bind(t, a, false), bind(t, b, true)
		if _, err := a.Place(t.Context(), "1@lid"); err == nil {
			t.Fatal("second call allowed")
		}
		out.progress(false)
		select {
		case <-out.ready:
			t.Fatal("early RTP counted as answer")
		default:
		}
		out.progress(true)
		setup, cancel := context.WithCancel(t.Context())
		l1, err := out.WaitAnswered(setup)
		if err != nil {
			t.Fatal(err)
		}
		in.progress(false)
		l2, err := in.Answer(setup)
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		if err = l1.WriteFrame(nil); err == nil {
			t.Fatal("accepted short frame")
		}
		for i := range 9 {
			buf := frame(float32(i) / 10)
			if err = l1.WriteFrame(buf); err != nil {
				t.Fatal(err)
			}
			clear(buf)
		}
		packet, err := (source{out}).ReadFrame()
		if err != nil || len(packet) != 960 || packet[0] != 0.3 || packet[320] != 0.4 || packet[640] != 0.5 {
			t.Fatal("outbound ordering or ownership")
		}
		in.receive(packet)
		clear(packet)
		for i := range 4 {
			before := time.Now()
			got, err := l2.ReadFrame(t.Context())
			want := float32(i+3) / 10
			if i == 3 {
				want = 0
			}
			if err != nil || len(got) != 320 || got[0] != want || time.Since(before) != 20*time.Millisecond {
				t.Fatal("inbound cadence, ownership or gap", i, err)
			}
		}
		if err := l1.Hangup(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err = l1.ReadFrame(t.Context()); err != io.EOF {
			t.Fatal(err)
		}
		if err = l1.WriteFrame(frame(1)); err != io.EOF {
			t.Fatal(err)
		}
		select {
		case <-l2.Done():
			t.Fatal("shared state")
		default:
		}
		select {
		case <-in.Ended():
			t.Fatal("answered call marked missed")
		default:
		}
		b.wa.DangerousInternals().DispatchEvent(&events.Disconnected{})
		time.Sleep(reconnectGrace + time.Second) // the socket stays down
		<-l2.Done()
		if l2.EndReason() != "disconnected" || len(b.stale) == 0 {
			t.Fatal("disconnect ignored")
		}
	})
}

func TestDeadlinesAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := login(t)
		defer l.Close()
		c := bind(t, l, false)
		if _, err := c.WaitAnswered(t.Context()); err == nil || c.EndReason() != "no_answer" {
			t.Fatal(err)
		}
		c = bind(t, l, true)
		if _, err := c.Answer(t.Context()); err == nil || c.EndReason() != "media_timeout" {
			t.Fatal(err)
		}
		c = bind(t, l, false)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := c.WaitAnswered(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		c = bind(t, l, true)
		c.answer = func(context.Context) error { panic("simulated panic") }
		if _, err := c.Answer(t.Context()); err != errPanic {
			t.Fatal(err)
		}
		<-c.Ended()
		if c.EndReason() != "engine_panic" {
			t.Fatal(c.EndReason())
		}
	})
}

func TestHookCoexistenceCloseFromDispatch(t *testing.T) {
	l := login(t)
	c := bind(t, l, true)
	var seen int
	l.wa.AddEventHandler(func(evt any) { seen++; l.Close() })
	// A malformed event panics in the call handler. The later listener must
	// still receive it and must be able to close under the dispatch RLock.
	di := l.wa.DangerousInternals()
	di.DispatchEvent((*events.CallTerminate)(nil))
	di.DispatchEvent(&events.CallOffer{})
	di.DispatchEvent(&events.CallReject{})
	if seen != 3 || !l.closed || c.EndReason() != "event_panic" {
		t.Fatal(seen, c.EndReason())
	}
	if _, err := l.reserveCall(false, false, nil); err == nil {
		t.Fatal("closed client not inert")
	}
}

func TestConcurrentEndOnce(t *testing.T) {
	l := login(t)
	var count atomic.Int32
	l.send = func(_ context.Context, node waBinary.Node) error {
		if node.GetChildren()[0].Tag != "reject" {
			t.Error("want reject")
		}
		count.Add(1)
		return nil
	}
	c := bind(t, l, true)
	var wg sync.WaitGroup
	for range 40 {
		wg.Go(func() { _ = c.Reject(t.Context()) })
		wg.Go(l.Close)
	}
	wg.Wait()
	<-c.Ended()
	if count.Load() != 1 {
		t.Fatal(count.Load())
	}
}

func ack(id, code string) *waBinary.Node {
	return &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": id, "class": "call", "error": code}}
}

func TestRecoveryAndReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := login(t)
		defer l.Close()
		var log bytes.Buffer
		l.log = zerolog.New(&log)
		c := bind(t, l, false)
		data := c.RecoveryData()
		var route mc.Route
		if err := json.Unmarshal(data, &route); err != nil || route.To != c.route.To || route.ID != "same" || len(route.Devices) != 1 {
			t.Fatal("route round trip")
		}
		di := l.wa.DangerousInternals()
		count := 0
		code := ""
		l.send = func(ctx context.Context, n waBinary.Node) error {
			count++
			term := n.GetChildren()[0]
			if n.Attrs["to"] != route.To || term.Tag != "terminate" || term.Attrs["call-id"] != route.ID || term.Attrs["call-creator"] != route.Creator || len(term.GetChildren()) != 1 {
				t.Error("bad terminate")
			}
			if !di.ReceiveResponse(ctx, ack(n.Attrs["id"].(string), code)) {
				t.Error("missing response waiter")
			}
			return nil
		}
		di.DispatchEvent(&events.Disconnected{})
		time.Sleep(reconnectGrace + time.Second) // the socket stays down
		<-c.done
		synctest.Wait() // the end report shares the log buffer
		di.DispatchEvent(&events.Connected{})
		synctest.Wait()
		if count != 1 || !strings.Contains(log.String(), `"status":"ack"`) || strings.Contains(log.String(), route.To.User) {
			t.Fatal("recovery logging")
		}
		code = "404"
		if err := l.EndStale(t.Context(), data); err != nil {
			t.Fatal(err)
		}
		code = "500"
		if err := l.EndStale(t.Context(), data); err == nil {
			t.Fatal("ignored error response")
		}
		if err := l.EndStale(t.Context(), nil); err == nil {
			t.Fatal("invalid data accepted")
		}
		var id string
		l.send = func(ctx context.Context, n waBinary.Node) error { id = n.Attrs["id"].(string); return nil }
		if err := l.EndStale(t.Context(), data); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if di.ReceiveResponse(t.Context(), ack(id, "")) {
			t.Fatal("waiter left behind")
		}
	})
}

func TestAckCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := login(t)
		defer l.Close()
		di := l.wa.DangerousInternals()
		for _, want := range []string{"server_error", "disconnected", "offer_timeout", "closed"} {
			c := bind(t, l, false)
			n := waBinary.Node{Tag: "call", Attrs: waBinary.Attrs{"id": want}, Content: []waBinary.Node{{Tag: "offer"}}}
			if err := c.send(t.Context(), n); err != nil {
				t.Fatal(err)
			}
			switch want {
			case "server_error":
				di.ReceiveResponse(t.Context(), ack(want, "500"))
			case "disconnected":
				di.ClearResponseWaiters(&waBinary.Node{Tag: "stream:error"})
			case "closed":
				l.Close()
			}
			<-c.done
			synctest.Wait()
			if c.EndReason() != want || di.ReceiveResponse(t.Context(), ack(want, "")) {
				t.Fatal(want, c.EndReason())
			}
		}
	})
}

func TestUnmanagedThenAttachedThenClosed(t *testing.T) {
	wa := whatsmeow.NewClient(&store.Device{}, waLog.Noop)
	var log bytes.Buffer
	var seen int
	wa.AddEventHandler(func(evt any) {
		if _, ok := evt.(*events.CallOffer); ok {
			seen++
		}
	})
	offer := &events.CallOffer{BasicCallMeta: types.BasicCallMeta{CallID: "synthetic", From: types.NewJID("123", types.HiddenUserServer)}, Data: &waBinary.Node{Tag: "offer"}}
	dispatch := func() { wa.DangerousInternals().DispatchEvent(offer) }
	dispatch()
	l := New(wa, zerolog.New(&log).With().Str("phone", "15550001111").Logger())
	dispatch()
	if log.Len() != 0 {
		t.Fatal("engaged before handler registration")
	}
	l.OnIncoming(func(callmedia.IncomingCall) { t.Error("invalid offer rang") })
	dispatch() // missing ciphertext, no network
	if !strings.Contains(log.String(), "offer_unavailable") || strings.Contains(log.String(), "15550001111") {
		t.Fatal("unexpected diagnostics")
	}
	l.Close()
	log.Reset()
	dispatch()
	if seen != 4 || log.Len() != 0 {
		t.Fatal("interfered with ordinary offer delivery", seen)
	}
}

func TestOutgoingHangupTargetsAnsweringDevice(t *testing.T) {
	l := login(t)
	defer l.Close()
	c := bind(t, l, false)
	dev := c.route.To
	dev.Device++
	l.wa.DangerousInternals().DispatchEvent(&events.CallAccept{BasicCallMeta: types.BasicCallMeta{CallID: c.ID(), From: dev}})
	sent := 0
	l.send = func(_ context.Context, n waBinary.Node) error {
		sent++
		if n.Attrs["to"] != dev || len(n.GetChildren()[0].GetChildren()) != 0 {
			t.Error("wrong terminate target")
		}
		return nil
	}
	if err := c.Hangup(t.Context()); err != nil || sent != 1 {
		t.Fatal(err, sent)
	}
}

// A muted peer sends no audio when the call connects. That must not end it.
func TestQuietPeerConnectsOnceRelayAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := login(t)
		defer l.Close()
		c := bind(t, l, true)
		c.direct.Stats.Allocated.Store(true)
		c.direct.Stats.RelayIn.Add(1)
		start := time.Now()
		leg, err := c.Answer(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(start); waited != quietPeerDelay {
			t.Errorf("connected after %s, want %s", waited, quietPeerDelay)
		}
		c.progress(false) // late first audio must not make it live twice
		time.Sleep(2 * mediaTimeout)
		select {
		case <-leg.Done():
			t.Fatalf("quiet call ended: %s", leg.EndReason())
		default:
		}
	})
}
