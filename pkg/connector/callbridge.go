package connector

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/wacall"
)

// A run belongs to one login, never to the Matrix user or the contact. Only
// the worker owns the state and handles. Event handlers just signal cancellation.
type callBridgeRun struct {
	ctx      context.Context
	stop     context.CancelFunc
	log      zerolog.Logger
	cfg      CallBridgeConfig
	login    networkid.UserLoginID
	loggedIn func() bool
	wa       callmedia.WhatsAppCalls
	mx       callmedia.MatrixCalls
	store    *callBridgeStore
	open     func(context.Context, string) (callmedia.RingRequest, error)
	remove   func(context.Context, callmedia.RingRequest) error
	notice   func(string, string, string)
	fallback func(context.Context, callmedia.IncomingCall)
	groups   *groupRun

	mu       sync.Mutex
	current  context.CancelFunc
	workers  sync.WaitGroup
	stale    []staleCall
	retrying bool        // a stale cleanup retry is scheduled
	down     *time.Timer // ends the current call if WhatsApp stays disconnected
	downGen  uint64
}

// callReconnectGrace: a dropped WhatsApp websocket usually reconnects within
// a second, and media runs over the UDP relay. pkg/wacall ends its own call
// after 15 s; this backstop covers setup phases with no WhatsApp call yet.
var callReconnectGrace = 20 * time.Second

// staleRetryInterval spaces retries of a failed WhatsApp terminate while the
// connection stays up (a reconnect retries at once).
var staleRetryInterval = 30 * time.Second

type callPhase string

const (
	preparingRoom  callPhase = "creating_room"
	ringingMatrix  callPhase = "ringing_matrix"
	answeringWA    callPhase = "answering_whatsapp"
	ringingWA      callPhase = "ringing_whatsapp"
	bridged        callPhase = "bridged"
	ending         callPhase = "ending"
	cleanupTimeout           = 10 * time.Second
)

type bridgedCall struct {
	run              *callBridgeRun
	id, peer         string
	video            bool
	log              zerolog.Logger
	phase            callPhase
	started          time.Time
	room             callmedia.RingRequest
	offer            callmedia.IncomingCall
	out              callmedia.OutgoingCall
	ring             callmedia.MatrixCall
	matrix, whatsapp callmedia.Leg
	members          []string // to ring in an outgoing group call
	failure          error
	tracked          time.Time // when the recovery row was written
}

// start reserves the slot synchronously so two simultaneous offers can't win.
func (r *callBridgeRun) start(peer string, offer callmedia.IncomingCall) bool {
	return r.startDirect(peer, offer, r.cfg.Video && offer != nil && offer.IsVideo())
}

func (r *callBridgeRun) startDirect(peer string, offer callmedia.IncomingCall, video bool) bool {
	return r.reserve(&bridgedCall{peer: peer, offer: offer, video: video})
}

func (r *callBridgeRun) launch(peer string, offer callmedia.IncomingCall, members []string) bool {
	return r.reserve(&bridgedCall{peer: peer, offer: offer, members: members})
}

func (r *callBridgeRun) reserve(c *bridgedCall) bool {
	peer, offer := c.peer, c.offer
	if _, group := groupJID(peer); group {
		c.video = false // group calls are audio only, whatever was offered
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return false
	}
	if r.current != nil {
		if offer != nil {
			r.workers.Go(func() {
				ctx, cancel := context.WithTimeout(r.ctx, cleanupTimeout)
				defer cancel()
				if !isEnded(offer.Ended()) {
					_ = offer.Reject(ctx)
				}
				r.notice(uuid.NewString(), peer, "Missed WhatsApp call (busy).")
			})
		}
		return false
	}
	ctx, cancel := context.WithCancel(r.ctx)
	r.current = cancel
	c.run, c.id = r, uuid.NewString()
	c.log = r.log.With().Str("call_id", c.id).Bool("incoming", offer != nil).Logger()
	r.workers.Go(func() {
		defer func() {
			cancel()
			r.mu.Lock()
			r.current = nil
			r.mu.Unlock()
		}()
		c.runCall(c.log.WithContext(ctx))
	})
	return true
}

// busyOffer: a second 1:1 call arrived during a call on this login. It is not
// declined (that would stop the user's phone ringing too); post a missed-call
// notice in the caller's chat instead. WhatsApp may repeat an offer.
func (r *callBridgeRun) busyOffer(o wacall.BusyOffer) {
	if r.ctx.Err() != nil || !callReplies.markCall(time.Now(), string(r.login), o.ID) {
		return
	}
	body := "Missed WhatsApp call while in another call."
	if o.Video {
		body = "Missed WhatsApp video call while in another call."
	}
	r.notice("busy-"+o.ID, o.PeerJID, body)
}

// interrupt: WhatsApp disconnected. Keep the call through callReconnectGrace.
func (r *callBridgeRun) interrupt() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil || r.down != nil {
		return
	}
	r.downGen++
	gen := r.downGen
	r.down = time.AfterFunc(callReconnectGrace, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.down == nil || r.downGen != gen {
			return
		}
		r.down = nil
		if r.current != nil {
			r.log.Info().Msg("WhatsApp stayed disconnected, ending the call")
			r.current()
		}
	})
}

// reconnected must be called with r.mu held.
func (r *callBridgeRun) reconnected() {
	if r.down != nil {
		r.down.Stop()
		r.down = nil
	}
}

func (r *callBridgeRun) close() {
	r.mu.Lock()
	r.stop()
	r.reconnected()
	r.mu.Unlock()
	r.wa.Close()
	r.workers.Wait()
}

func (c *bridgedCall) transition(next callPhase) {
	c.phase = next
	c.log.Debug().Str("phase", string(next)).Msg("Call state changed")
}

func isEnded(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Bind setup to the other party's continued presence. Check the channel
// synchronously too, including when a late success races cancellation.
func watchCall(ctx context.Context, ended <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	if isEnded(ended) {
		cancel()
	} else {
		go func() {
			select {
			case <-ended:
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	return ctx, cancel
}

func (c *bridgedCall) runCall(ctx context.Context) {
	defer c.finish(ctx)
	c.transition(preparingRoom)
	var err error
	if c.offer != nil {
		var cancel context.CancelFunc
		ctx, cancel = watchCall(ctx, c.offer.Ended())
		defer cancel()
		if ctx.Err() != nil || !c.persist(ctx, c.offer) {
			return
		}
	}
	mctx, stopRing := context.WithTimeout(ctx, c.run.cfg.RingTimeout)
	defer stopRing()
	if mctx.Err() != nil {
		return
	}
	c.room, err = c.run.open(mctx, c.peer)
	if err != nil || mctx.Err() != nil {
		if errors.Is(err, errEncryptedCallRoom) {
			c.log.Error().Msg("Homeserver encrypted the private call room, cannot ring MatrixRTC. Check encryption_enabled_by_default_for_room_type")
		} else if ctx.Err() == nil {
			c.log.Warn().Msg("Could not prepare a private Matrix call room")
			c.log.Debug().Err(err).Msg("Call room setup failed")
		}
		return
	}
	c.ring, err = c.ringMatrix(mctx)
	if err != nil || c.ring == nil {
		c.log.Debug().Err(err).Msg("Failed to ring Matrix")
		return
	}
	c.transition(ringingMatrix)
	c.log.Debug().Str("matrix_call_id", c.ring.ID()).Msg("Ringing Matrix")
	c.matrix, err = c.ring.WaitAnswered(mctx)
	if err != nil || c.matrix == nil || mctx.Err() != nil || isEnded(c.matrix.Done()) {
		return
	}
	stopRing()

	wctx, stop := watchCall(ctx, c.matrix.Done())
	defer stop()
	wctx, timeout := context.WithTimeout(wctx, c.run.cfg.RingTimeout)
	defer timeout()
	if wctx.Err() != nil {
		return
	}
	if c.offer != nil {
		if isEnded(c.offer.Ended()) || !c.joining(wctx) {
			return
		}
		c.transition(answeringWA)
		c.whatsapp, err = c.answerWA(wctx)
	} else {
		c.transition(ringingWA)
		c.out, err = c.place(wctx)
		c.failure = err
		if err != nil || c.out == nil || !c.persist(wctx, c.out) || wctx.Err() != nil {
			return
		}
		c.whatsapp, err = c.out.WaitAnswered(wctx)
	}
	if err != nil || c.whatsapp == nil || wctx.Err() != nil {
		c.failure = err
		return
	}
	timeout()
	stop()
	c.started = time.Now()
	c.transition(bridged)
	defer c.startVideo(ctx)()
	defer c.run.groups.during(c.peer, c.whatsapp)()
	pumpCallAudio(ctx, c.matrix, c.whatsapp)
}

func (c *bridgedCall) persist(ctx context.Context, call interface {
	ID() string
	RecoveryData() []byte
}) bool {
	c.log.Debug().Str("whatsapp_call_id", call.ID()).Msg("Tracking WhatsApp call")
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := c.run.store.track(ctx, c.run.login, c.id, call.RecoveryData()); err != nil {
		c.log.Error().Msg("Could not persist call recovery data")
		return false
	}
	c.tracked = time.Now()
	return true
}

// finish is the sole owner of teardown, including partially created rooms
// and legs returned after a deadline. Never pass a cancelled setup context.
func (c *bridgedCall) finish(ctx context.Context) {
	duration := time.Since(c.started).Round(time.Second)
	phase := c.phase
	c.transition(ending)
	base := context.WithoutCancel(ctx)
	cleanup, cancel := context.WithTimeout(base, cleanupTimeout)
	defer cancel()
	var wg sync.WaitGroup
	wg.Go(func() {
		var err error
		switch {
		case c.matrix != nil:
			err = c.matrix.Hangup(cleanup)
		case c.ring != nil:
			err = c.ring.Cancel(cleanup)
		}
		if err != nil {
			c.log.Warn().Msg("Matrix call cleanup failed")
		}
	})
	var err error
	fallback := false
	answeredElsewhere := false
	switch {
	case c.whatsapp != nil:
		err = c.whatsapp.Hangup(cleanup)
	case c.out != nil:
		err = c.out.Cancel(cleanup)
	case c.offer != nil && isEnded(c.offer.Ended()):
		switch c.offer.EndReason() {
		case "accepted_elsewhere", "answered_elsewhere":
			answeredElsewhere = true
		}
	case c.offer != nil:
		fallback = phase == preparingRoom && ctx.Err() == nil
		err = c.offer.Reject(cleanup)
	}
	if err == nil {
		err = c.run.store.forget(cleanup, c.id)
	}
	if err != nil {
		c.log.Warn().Msg("WhatsApp cleanup failed, retaining recovery record")
		c.retryCleanup()
	}
	wg.Wait()
	if c.room.RoomID != "" {
		roomCtx, done := context.WithTimeout(base, cleanupTimeout)
		defer done()
		if c.run.remove(roomCtx, c.room) != nil {
			c.log.Warn().Msg("Call room cleanup failed, will retry")
		}
	}
	if fallback && ctx.Err() == nil {
		c.run.fallback(ctx, c.offer)
	}
	body := "Missed WhatsApp call."
	if answeredElsewhere {
		body = "WhatsApp call answered on another device."
	}
	if c.offer == nil {
		body = "Outgoing WhatsApp call did not connect."
	}
	if !c.started.IsZero() {
		body = "WhatsApp call ended (" + duration.String() + ")."
	}
	c.log.Info().Str("last_phase", string(phase)).Msg("Call ended")
	c.run.notice(c.id, c.peer, c.summary(body, c.failure))
}

// Both legs pace reads and bound writes (drop oldest). Don't queue frames
// here. Cancel and join both readers before handing legs back to teardown.
func pumpCallAudio(ctx context.Context, a, b callmedia.Leg) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	copyAudio := func(from, to callmedia.Leg) {
		defer cancel()
		for ctx.Err() == nil {
			frame, err := from.ReadFrame(ctx)
			if err != nil || len(frame) != callmedia.FrameSamples || ctx.Err() != nil || to.WriteFrame(frame) != nil {
				return
			}
		}
	}
	wg.Go(func() { copyAudio(a, b) })
	wg.Go(func() { copyAudio(b, a) })
	select {
	case <-ctx.Done():
	case <-a.Done():
	case <-b.Done():
	}
	cancel()
	wg.Wait()
}
