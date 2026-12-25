//lint:file-ignore SA1019 Call signalling is only reachable through DangerousInternals.

// Package wacall adapts one whatsmeow login to the callmedia audio contract.
package wacall

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	mc "github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

type client struct {
	wa       *whatsmeow.Client
	log      zerolog.Logger
	send     func(context.Context, waBinary.Node) error
	handler  uint32
	lifetime context.Context
	shutdown context.CancelFunc
	mu       sync.Mutex
	incoming func(callmedia.IncomingCall)
	active   *call
	closed   bool
	stale    []byte
	videoOK  bool
	groups   groupSetup

	down      bool        // websocket lost, waiting out reconnectGrace
	downTimer *time.Timer // ends the active call when the grace runs out
	downGen   uint64      // identifies the current downTimer
	busy      func(BusyOffer)
}

// New adds one ordinary event listener. Construction is safe before
// Connect or while connected. Avoid inheriting login IDs in log fields.
func New(wa *whatsmeow.Client, log zerolog.Logger) callmedia.WhatsAppCalls {
	log = log.With().Reset().Str("component", "wacall").Logger()
	l := &client{wa: wa, log: log, send: wa.DangerousInternals().SendNode}
	l.lifetime, l.shutdown = context.WithCancel(context.Background())
	l.handler = wa.AddEventHandler(l.handle)
	return l
}

func (l *client) OnIncoming(fn func(callmedia.IncomingCall)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		l.incoming = fn
	}
}

func (l *client) Close() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	l.shutdown()
	l.incoming, l.busy = nil, nil
	l.stopGraceLocked()
	c := l.active
	l.mu.Unlock()
	// dispatchEvent holds an RLock across all callbacks.
	go l.wa.RemoveEventHandler(l.handler)
	if c != nil {
		_ = c.end(context.Background(), "closed", true)
	}
}

func (l *client) reserveCall(incoming, video bool, group *groupState) (*call, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || (incoming && l.incoming == nil) {
		return nil, io.ErrClosedPipe
	}
	if l.active != nil {
		return nil, errors.New("wacall: login already busy")
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &call{login: l, incoming: incoming, video: video, group: group, started: time.Now(), ctx: ctx, cancel: cancel,
		ready: make(chan struct{}), ended: make(chan struct{}), done: make(chan struct{})}
	c.direct = mc.NewDirect(ctx, l.wa, c.send, c.attach)
	c.direct.SetPanicLogger(l.log)
	if l.videoOK && group == nil {
		c.controls = make(chan *events.UnknownCallEvent, 8)
		c.direct.AdvertiseVideo()
	}
	l.active = c
	return c, nil
}

func directJID(j types.JID) bool {
	return j.User != "" && (j.Server == types.DefaultUserServer || j.Server == types.HiddenUserServer)
}

func (l *client) Place(ctx context.Context, peer string) (out callmedia.OutgoingCall, err error) {
	return l.place(ctx, peer, false)
}
func (l *client) place(ctx context.Context, peer string, video bool) (out callmedia.OutgoingCall, err error) {
	jid, err := types.ParseJID(peer)
	if err != nil || !directJID(jid) {
		return nil, errors.New("wacall: expected a user JID")
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	c, err := l.reserveCall(false, video, nil)
	if err != nil {
		return nil, err
	}
	defer c.recoverSetup(&err)
	setup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	defer context.AfterFunc(c.ctx, cancel)()
	place := c.direct.Place
	if video && c.controls != nil {
		place = c.direct.PlaceVideo
	}
	if err = place(setup, jid.ToNonAD().String()); err != nil {
		l.log.Debug().Err(err).Msg("WhatsApp offer failed")
		_ = c.end(context.Background(), "offer_failed", false)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("wacall: could not send offer")
	}
	if ctx.Err() != nil {
		_ = c.Cancel(context.Background())
		return nil, ctx.Err()
	}
	return c, nil
}

// Keep recovery inside this handler. A panic reaching whatsmeow would skip
// the remaining listeners for the event.
func (l *client) handle(evt any) {
	var c *call
	defer func() {
		if v := recover(); v != nil {
			l.logPanic("event", v)
			if c != nil {
				_ = c.end(context.Background(), "event_panic", true)
			}
		}
	}()
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	c = l.active
	bound := c != nil && c.bound
	l.mu.Unlock()
	if l.handleGroup(evt, c, bound) {
		return
	}
	switch ev := evt.(type) {
	case *events.Disconnected, *events.StreamError:
		l.socketDown(false)
	case *events.ManualLoginReconnect, events.PermanentDisconnect:
		l.socketDown(true)
	case *events.Connected:
		l.socketUp()
		l.mu.Lock()
		stale := l.stale
		l.stale = nil
		l.mu.Unlock()
		if len(stale) > 0 {
			go l.EndStale(context.Background(), stale)
		}
	case *events.CallOffer:
		if ev.Data == nil || ev.CallID == "" {
			return
		}
		attrs := ev.Data.AttrGetter()
		if attrs.OptionalString("is_call_ended") == "1" || attrs.OptionalString("terminate_reason") != "" {
			if bound {
				c.direct.Handle(ev)
			}
			return
		}
		if !directJID(ev.From) || (!ev.Timestamp.IsZero() && time.Since(ev.Timestamp) >= 30*time.Second) {
			return
		}
		if c != nil {
			l.reportBusy(ev, signaling.OfferHasVideo(ev.Data))
			return
		}
		c, _ = l.reserveCall(true, signaling.OfferHasVideo(ev.Data), nil)
		if c == nil {
			return
		}
		l.mu.Lock()
		if c.reason != "" {
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()
		c.direct.Offer(ev)
		l.mu.Lock()
		fn, bound := l.incoming, c.bound
		l.mu.Unlock()
		if !bound || fn == nil {
			_ = c.end(context.Background(), "offer_unavailable", false)
		} else if c.ctx.Err() == nil {
			fn(c)
		}
	case *events.UnknownCallEvent:
		if bound && c.controls != nil && ev != nil && ev.Node != nil {
			select {
			case c.controls <- ev:
			default:
			}
		}
	case *events.CallAccept:
		if bound && ev != nil {
			l.mu.Lock()
			if !c.incoming && c.reason == "" && ev.CallID == c.route.ID && directJID(ev.From) {
				c.answeredBy = ev.From
			}
			l.mu.Unlock()
			c.direct.Handle(ev)
		}
	case *events.CallPreAccept, *events.CallRelayLatency, *events.CallTransport, *events.CallTerminate, *events.CallReject:
		if bound {
			c.direct.Handle(evt)
		}
	}
}
