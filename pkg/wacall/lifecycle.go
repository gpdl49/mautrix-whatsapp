package wacall

import (
	"context"
	"fmt"
	"runtime"
	"runtime/debug"
	"time"

	"go.mau.fi/whatsmeow/types/events"
)

// A dropped WhatsApp websocket usually reconnects within a second. Media runs
// over the UDP relay, so a call survives the gap. End it only if the socket
// stays down for the whole grace period.
var reconnectGrace = 15 * time.Second

// A peer that vanished without a terminate would otherwise hold the call slot
// until someone hangs up. A present peer keeps sending RTCP sender reports
// even when muted, so silence from the relay for this long means it is gone.
var (
	mediaInactivity = 60 * time.Second
	inactivityCheck = 5 * time.Second
)

// socketDown starts the grace period. With now set (a permanent disconnect)
// the active call ends at once.
func (l *client) socketDown(now bool) {
	l.mu.Lock()
	l.down = true
	c := l.active
	if now {
		l.stopGraceLocked()
	} else if l.downTimer == nil {
		l.downGen++
		gen := l.downGen
		l.downTimer = time.AfterFunc(reconnectGrace, func() { l.graceExpired(gen) })
	}
	l.mu.Unlock()
	if now && c != nil {
		c.disconnected()
	}
}

func (l *client) socketUp() {
	l.mu.Lock()
	l.down = false
	l.stopGraceLocked()
	l.mu.Unlock()
}

func (l *client) stopGraceLocked() {
	if l.downTimer != nil {
		l.downTimer.Stop()
		l.downTimer = nil
	}
}

func (l *client) graceExpired(gen uint64) {
	l.mu.Lock()
	if l.downTimer == nil || l.downGen != gen || !l.down || l.closed {
		l.mu.Unlock()
		return
	}
	l.downTimer = nil
	c := l.active
	l.mu.Unlock()
	if c != nil {
		l.log.Info().Str("call_ref", callRef(c.ID())).Msg("WhatsApp connection did not come back, ending the call")
		c.disconnected()
	}
}

// BusyOffer is a 1:1 offer that arrived while this login was already in a
// call. It is not declined: a decline from a linked device stops the call
// ringing on the user's phone too.
type BusyOffer struct {
	ID, PeerJID string
	Video       bool
}

// OnBusy sets the listener for offers that arrive while a call is active. It
// runs on its own goroutine.
func (l *client) OnBusy(fn func(BusyOffer)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		l.busy = fn
	}
}

func (l *client) reportBusy(ev *events.CallOffer, video bool) {
	peer := ev.CallCreator
	if peer.IsEmpty() {
		peer = ev.From
	}
	l.mu.Lock()
	fn, c := l.busy, l.active
	same := c != nil && (c.route.ID == ev.CallID)
	l.mu.Unlock()
	if fn == nil || same || !directJID(peer) {
		return
	}
	offer := BusyOffer{ID: ev.CallID, PeerJID: peer.ToNonAD().String(), Video: video}
	go func() {
		defer l.recoverPanic("busy listener")
		fn(offer)
	}()
}

// watchMedia ends a live call once the relay has carried nothing from the
// peer for mediaInactivity.
func (c *call) watchMedia() {
	defer c.login.recoverPanic("media watchdog")
	ticker := time.NewTicker(inactivityCheck)
	defer ticker.Stop()
	s := &c.direct.Stats
	last, quietSince := s.RTPIn.Load()+s.RTCPIn.Load(), time.Now()
	for {
		select {
		case <-c.done:
			return
		case now := <-ticker.C:
			if n := s.RTPIn.Load() + s.RTCPIn.Load(); n != last {
				last, quietSince = n, now
			} else if now.Sub(quietSince) >= mediaInactivity {
				c.login.log.Info().Str("call_ref", callRef(c.ID())).Msg("No media from the WhatsApp peer, ending the call")
				_ = c.end(context.Background(), "media_inactive", true)
				return
			}
		}
	}
}

// recoverPanic logs a recovered panic at warn and its stack at debug. Only
// runtime errors keep their message: other values may carry packet bytes.
func (l *client) recoverPanic(where string) {
	if v := recover(); v != nil {
		l.logPanic(where, v)
	}
}

func (l *client) logPanic(where string, v any) {
	summary := fmt.Sprintf("%T", v)
	if err, ok := v.(runtime.Error); ok {
		summary = err.Error()
	}
	l.log.Warn().Str("where", where).Str("panic", summary).Msg("Recovered WhatsApp call panic")
	l.log.Debug().Bytes("stack", debug.Stack()).Msg("WhatsApp call panic stack")
}
