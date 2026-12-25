//lint:file-ignore SA1019 Call signalling is only reachable through DangerousInternals.

package wacall

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func liveCall(t *testing.T, l *client) *call {
	t.Helper()
	c := bind(t, l, false)
	c.progress(false)
	c.progress(true)
	<-c.ready
	return c
}

// A websocket drop that reconnects within the grace keeps the call.
func TestTransientDisconnectKeepsCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := login(t)
		defer l.Close()
		var sent atomic.Int32
		l.send = func(context.Context, waBinary.Node) error { sent.Add(1); return nil }
		c := liveCall(t, l)
		di := l.wa.DangerousInternals()
		di.DispatchEvent(&events.Disconnected{})
		time.Sleep(time.Second)
		di.DispatchEvent(&events.Connected{})
		time.Sleep(2 * reconnectGrace)
		synctest.Wait()
		if c.EndReason() != "" || sent.Load() != 0 {
			t.Fatalf("call ended (%q) or signalled (%d) after a 1 s drop", c.EndReason(), sent.Load())
		}
		di.DispatchEvent(&events.StreamError{Code: "515"})
		time.Sleep(reconnectGrace / 2)
		di.DispatchEvent(&events.Connected{})
		synctest.Wait()
		if c.EndReason() != "" {
			t.Fatal("stream error ended the call")
		}
		_ = c.Hangup(t.Context())
	})
}

// The socket does not come back: the call ends after the grace and is
// terminated on the next connection.
func TestDisconnectEndsCallAfterGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := login(t)
		defer l.Close()
		c := liveCall(t, l)
		di := l.wa.DangerousInternals()
		di.DispatchEvent(&events.Disconnected{})
		time.Sleep(reconnectGrace - time.Second)
		if c.EndReason() != "" {
			t.Fatal("ended before the grace")
		}
		time.Sleep(2 * time.Second)
		<-c.done
		l.mu.Lock()
		stale := len(l.stale) > 0
		l.mu.Unlock()
		if c.EndReason() != "disconnected" || !stale {
			t.Fatalf("reason %q, stale %v", c.EndReason(), stale)
		}
	})
}

// A permanent disconnect still ends the call at once.
func TestPermanentDisconnectEndsCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := login(t)
		defer l.Close()
		c := liveCall(t, l)
		l.wa.DangerousInternals().DispatchEvent(&events.LoggedOut{})
		synctest.Wait()
		if c.EndReason() != "disconnected" {
			t.Fatal(c.EndReason())
		}
	})
}

// A peer that vanished without a terminate: the call ends after the
// inactivity timeout. Peer RTCP keeps it alive.
func TestMediaInactivityEndsCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := login(t)
		defer l.Close()
		var sent atomic.Int32
		l.send = func(context.Context, waBinary.Node) error { sent.Add(1); return nil }
		c := liveCall(t, l)
		for range 4 {
			time.Sleep(mediaInactivity / 2)
			c.direct.Stats.RTCPIn.Add(1) // a muted peer's sender reports
		}
		synctest.Wait()
		if c.EndReason() != "" {
			t.Fatal("ended while the peer sent RTCP")
		}
		time.Sleep(mediaInactivity + 2*inactivityCheck)
		<-c.done
		if c.EndReason() != "media_inactive" || sent.Load() != 1 {
			t.Fatalf("reason %q, terminates %d", c.EndReason(), sent.Load())
		}
	})
}

// Formerly TestReviewSecondOfferWhileBusyIsDropped: a second 1:1 offer during
// a call is reported to the connector, not declined, and does not ring.
func TestSecondOfferWhileBusyIsReported(t *testing.T) {
	l := login(t)
	defer l.Close()
	var rang, sent atomic.Int32
	l.OnIncoming(func(callmedia.IncomingCall) { rang.Add(1) })
	l.send = func(context.Context, waBinary.Node) error { sent.Add(1); return nil }
	busy := make(chan BusyOffer, 2)
	l.OnBusy(func(o BusyOffer) { busy <- o })
	bind(t, l, true) // a call is ringing or live
	before := sent.Load()
	offer := func(id string, from types.JID) {
		l.handle(&events.CallOffer{
			BasicCallMeta: types.BasicCallMeta{From: from, CallCreator: from, CallID: id, Timestamp: time.Now()},
			Data:          &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"call-id": id, "call-creator": from.String()}},
		})
	}
	from := types.NewJID("15550002222", types.DefaultUserServer)
	from.Device = 3
	offer("same", from) // a repeat of the active call's own offer
	offer("second", from)
	select {
	case o := <-busy:
		if o.ID != "second" || o.PeerJID != "15550002222@s.whatsapp.net" || o.Video {
			t.Fatalf("busy offer %+v", o)
		}
	case <-time.After(time.Second):
		t.Fatal("busy offer not reported")
	}
	time.Sleep(50 * time.Millisecond)
	if rang.Load() != 0 || sent.Load() != before || len(busy) != 0 {
		t.Fatalf("rang=%d sent=%d extra=%d", rang.Load(), sent.Load()-before, len(busy))
	}
}
