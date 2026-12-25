package wacall

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	mc "github.com/purpshell/meowcaller"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

var errPanic = errors.New("wacall: recovered call engine panic")

type call struct {
	login              *client
	direct             *mc.Direct
	raw                *mc.Call
	controls           chan *events.UnknownCallEvent
	ctx                context.Context
	cancel             context.CancelFunc
	started            time.Time
	incoming, video    bool
	ready, done, ended chan struct{}

	// login.mu protects setup, deadlines and the first terminal transition.
	route                                   mc.Route
	answeredBy                              types.JID
	bound, answering, accepted, media, live bool
	answer                                  func(context.Context) error
	reason                                  string
	timer                                   *time.Timer
	ticker                                  *time.Ticker

	in, out                       pcm
	samplesIn, framesOut, audible atomic.Uint64
	ackCode                       atomic.Int64

	group *groupState // nil in a 1:1 call
}

func (c *call) ID() string             { return c.route.ID }
func (c *call) PeerJID() string        { return c.route.Creator.ToNonAD().String() }
func (c *call) IsVideo() bool          { return c.video }
func (c *call) Done() <-chan struct{}  { return c.done }
func (c *call) Ended() <-chan struct{} { return c.ended }
func (c *call) RecoveryData() []byte {
	if c.onlyRang() {
		data, _ := json.Marshal(ringingRecovery{Ringing: true})
		return data
	}
	return c.routeData()
}
func (c *call) EndReason() string {
	c.login.mu.Lock()
	defer c.login.mu.Unlock()
	return c.reason
}

// Attach before sending offer/preaccept. Even a synchronous reply must
// find the listeners. One-shot callbacks cannot be reconstructed from Phase.
func (c *call) attach(raw *mc.Call, route mc.Route) bool {
	c.login.mu.Lock()
	defer c.login.mu.Unlock()
	if c.reason != "" || c.login.closed {
		return false
	}
	if route.Creator.IsEmpty() {
		route.Creator = route.To
	}
	c.route, c.answer, c.bound = route, raw.AnswerAudio, true
	c.raw = raw
	if c.group != nil {
		c.group.raw = raw
	}
	raw.Receive(mc.SinkFunc(c.receive))
	raw.Play(source{c})
	raw.OnReady(func() { c.progress(false) })
	raw.OnPeerAccept(func() { c.progress(true) })
	raw.OnEnd(func(reason string) {
		// A timed-out offer write may already be on the wire.
		notify := reason == "media_panic" || reason == "send_failed" || reason == "media_lost" || reason == "offer_failed"
		_ = c.end(context.Background(), safeReason(reason), notify)
	})
	c.timer = time.AfterFunc(60*time.Second, func() { _ = c.end(context.Background(), "ring_timeout", true) })
	return true
}

// A relay may send comfort noise before the callee accepts, so decoded audio
// alone never makes the call live: it also needs the accept, in either order.
func (c *call) progress(accept bool) {
	c.login.mu.Lock()
	defer c.login.mu.Unlock()
	if c.reason != "" || c.live {
		return
	}
	if accept && !c.accepted {
		c.accepted = true
		c.timer.Stop()
		c.timer = time.AfterFunc(quietPeerDelay, c.checkRelay)
	} else if !accept {
		c.media = true
	}
	if c.accepted && c.media {
		c.goLive()
	}
}

// The peer may be muted when the call connects and send no audio at all. After
// a short wait, a relay that answers us is enough to treat the call as up.
const (
	quietPeerDelay = 6 * time.Second
	mediaTimeout   = 18 * time.Second
)

func (c *call) checkRelay() {
	c.login.mu.Lock()
	defer c.login.mu.Unlock()
	if c.reason != "" || c.live {
		return
	}
	if s := &c.direct.Stats; s.Allocated.Load() && s.RelayIn.Load() > 0 {
		c.login.log.Info().Str("call_ref", callRef(c.ID())).Msg("WhatsApp relay is up but no audio received yet, connecting the call anyway")
		c.goLive()
		return
	}
	c.timer = time.AfterFunc(mediaTimeout-quietPeerDelay, func() { _ = c.end(context.Background(), "media_timeout", true) })
}

// goLive must be called with login.mu held.
func (c *call) goLive() {
	c.timer.Stop()
	c.live = true
	c.ticker = time.NewTicker(interval)
	close(c.ready)
	if c.group == nil { // a group call leaves by roster (aloneTimeout)
		go c.watchMedia()
	}
}

func (c *call) recoverSetup(err *error) {
	if v := recover(); v != nil {
		c.login.logPanic("setup", v)
		*err = errPanic
		_ = c.end(context.Background(), "engine_panic", true)
	}
}

func (c *call) Answer(ctx context.Context) (leg callmedia.Leg, err error) {
	return c.accept(ctx, false)
}
func (c *call) accept(ctx context.Context, video bool) (leg callmedia.Leg, err error) {
	defer c.recoverSetup(&err)
	c.login.mu.Lock()
	if c.answering || c.reason != "" || !c.incoming {
		c.login.mu.Unlock()
		return nil, errors.New("wacall: no longer ringing")
	}
	c.answering = true
	c.login.mu.Unlock()
	if ctx.Err() != nil {
		_ = c.Reject(context.Background())
		return nil, ctx.Err()
	}
	answer := c.answer
	if video && c.controls != nil && c.video {
		answer = func(ctx context.Context) error { return c.direct.AnswerVideo(ctx, c.raw) }
	}
	if err = answer(ctx); err != nil {
		_ = c.end(context.Background(), "accept_failed", true)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("wacall: could not send accept")
	}
	c.progress(true)
	return c.WaitAnswered(ctx)
}

func (c *call) WaitAnswered(ctx context.Context) (callmedia.Leg, error) {
	if ctx.Err() != nil {
		_ = c.Cancel(context.Background())
		return nil, ctx.Err()
	}
	select {
	case <-ctx.Done():
		_ = c.Cancel(context.Background())
		return nil, ctx.Err()
	case <-c.ready:
		if c.ctx.Err() == nil {
			return c, nil
		}
	case <-c.done:
	}
	return nil, errors.New("wacall: " + c.EndReason())
}

func (c *call) Hangup(ctx context.Context) error { return c.end(ctx, "hangup", true) }
func (c *call) Cancel(ctx context.Context) error { return c.end(ctx, "cancelled", true) }
func (c *call) Reject(ctx context.Context) error { return c.end(ctx, "rejected", true) }

func (c *call) disconnected() {
	_ = c.end(context.Background(), "disconnected", false)
}

// Only one owner sends terminal signalling. Never hold login.mu across
// Stop (which can synchronously re-enter via OnEnd) or network I/O.
func (c *call) end(ctx context.Context, reason string, notify bool) (err error) {
	l := c.login
	l.mu.Lock()
	if c.reason != "" || (reason == "ring_timeout" && c.accepted) || (reason == "media_timeout" && c.live) {
		l.mu.Unlock()
		return nil
	}
	if reason == "ring_timeout" {
		reason = "no_answer"
	}
	c.reason = reason
	if c.timer != nil {
		c.timer.Stop()
	}
	if c.ticker != nil {
		c.ticker.Stop()
	}
	c.cancel()
	if reason == "disconnected" && c.bound {
		if l.down {
			l.stale = c.RecoveryData() // terminated on the next Connected
		} else {
			notify = true // the socket is back already
		}
	}
	if !c.live {
		close(c.ended)
	}
	close(c.done)
	l.active = nil
	l.mu.Unlock()

	defer func() {
		if recover() != nil {
			err = errPanic
		}
		c.report(err)
	}()
	if !c.bound {
		return nil
	}
	c.direct.Stop(c.ID(), reason)
	if !notify || c.onlyRang() {
		return nil
	}
	reject := c.incoming && !c.accepted && !c.answering
	if reason == "rejected" && !c.accepted {
		reject = true
	}
	reject = reject && c.group == nil
	route := c.route
	if !c.answeredBy.IsEmpty() {
		route.To, route.Devices = c.answeredBy, nil
	}
	node := l.terminal(route, reject)
	sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err = l.send(sendCtx, node); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("wacall: end signal failed")
	}
	return nil
}

// Never propagate arbitrary server strings or raw JIDs to higher log levels.
func safeReason(s string) string {
	switch s {
	case "accepted_elsewhere", "rejected_elsewhere", "declined_elsewhere", "busy", "enc", "rejected", "declined", "timeout", "no_answer", "cancelled", "hangup", "terminate", "media_lost", "media_panic", "send_failed", "offer_failed":
		return s
	default:
		return "remote_end"
	}
}

// Correlate both ends of a bridged call without logging a remote-supplied ID.
func callRef(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:6])
}

func (c *call) report(err error) {
	s := &c.direct.Stats
	first := int64(-1)
	if ms := s.FirstAudio.Load(); ms != 0 {
		first = ms - c.started.UnixMilli()
	}
	c.login.log.Info().Str("call_ref", callRef(c.ID())).Bool("incoming", c.incoming).Bool("video_offer", c.video).Bool("group", c.group != nil).
		Str("reason", c.reason).Bool("end_signal_failed", err != nil).
		Int64("duration_ms", time.Since(c.started).Milliseconds()).Int64("first_audio_ms", first).
		Bool("accepted", c.accepted).Bool("relay_selected", s.RelaySelected.Load()).
		Bool("allocated", s.Allocated.Load()).Bool("relay_reported", s.Reported.Load()).
		Int64("ack_error", c.ackCode.Load()).Uint64("relay_packets_in", s.RelayIn.Load()).
		Uint64("rtp_packets_in", s.RTPIn.Load()).Uint64("audio_packets_in", s.AudioIn.Load()).
		Uint64("audio_packets_out", s.AudioOut.Load()).Uint64("decode_failures", s.DecodeFailures.Load()).
		Uint64("send_failures", s.SendFailures.Load()).Uint64("epochs_missed", s.EpochsMissed.Load()).Uint64("frames_in", c.samplesIn.Load()/samples).
		Uint64("frames_out", c.framesOut.Load()).Uint64("audible_chunks_in", c.audible.Load()).
		Uint64("samples_dropped_in", c.in.dropped.Load()).Uint64("samples_dropped_out", c.out.dropped.Load()).
		Msg("WhatsApp call ended")
}
