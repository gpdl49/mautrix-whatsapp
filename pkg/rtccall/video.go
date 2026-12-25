package rtccall

import (
	"context"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/callvideo"
)

var _ callmedia.VideoRinger = (*Client)(nil)
var _ callmedia.VideoLeg = leg{}

func (c *Client) RingVideo(ctx context.Context, req callmedia.RingRequest, initial bool) (callmedia.MatrixCall, error) {
	return c.ring(ctx, req, initial)
}

func (k *call) callIntent() string {
	if k.initialVideo {
		return "video"
	}
	return "audio"
}

// Follow the audio leg across SFU replacements. Identity sets are immutable
// snapshots of live memberships, replaced under k.mu by watch.
func (l leg) RunVideo(ctx context.Context, fromMX, toMX *callmedia.VideoStream, opts callmedia.VideoOptions) {
	k := l.k
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	var current *sfuConn
	stop := func() {}
	defer func() { stop() }()
	for ctx.Err() == nil && k.life.Err() == nil {
		k.mu.Lock()
		s, _ := k.sfu.(*sfuConn)
		k.mu.Unlock()
		if s != current {
			if current != nil {
				stop()
				stop = func() {}
				fromMX.Push(callmedia.VideoFrame{Off: true})
				toMX.Discard()
			}
			current = s
			if s != nil {
				v := cameras{room: s.room, log: k.log, opts: opts, allowed: func(identity string) bool {
					k.mu.Lock()
					defer k.mu.Unlock()
					return k.sfu == s && k.videoIdentities[identity]
				}}
				life, cancel := context.WithCancel(ctx)
				done := make(chan struct{})
				upright := callmedia.NewVideoStream()
				pause := make(chan time.Duration, 1)
				go v.worker(func() { v.publish(life, upright, pauser(pause)) })
				var encoders sync.WaitGroup
				encoders.Go(func() {
					keepConverting(life, pause, func(ctx context.Context) {
						v.worker(func() { callvideo.Upright(ctx, toMX, upright, opts, k.log) })
					}, toMX.Discard)
				})
				encoders.Go(func() {
					v.worker(func() { v.receive(life, fromMX) })
				})
				go func() { encoders.Wait(); close(done) }()
				// Reap the encoders. The publisher can be waiting for an SDK
				// signalling timeout and closes its own track when it returns.
				stop = func() { cancel(); <-done }
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-k.life.Done():
			return
		case <-ticker.C:
		}
	}
}

// pauser asks keepConverting to pause, replacing a pause not yet taken.
func pauser(pause chan time.Duration) func(time.Duration) {
	return func(d time.Duration) {
		for {
			select {
			case pause <- d:
				return
			default:
			}
			select {
			case <-pause:
			default:
			}
		}
	}
}

// keepConverting runs convert until life ends. A pause stops it, which
// releases its encoder, and starts it again after the delay. discard drops
// the pictures that queued meanwhile.
func keepConverting(life context.Context, pause <-chan time.Duration, convert func(context.Context), discard func()) {
	for life.Err() == nil {
		ctx, cancel := context.WithCancel(life)
		done := make(chan struct{})
		go func() { defer close(done); convert(ctx) }()
		var delay time.Duration
		select {
		case <-life.Done():
		case delay = <-pause:
		case <-done:
			// convert gave up on its own: wait for the call or a pause.
			select {
			case <-life.Done():
			case delay = <-pause:
			}
		}
		cancel()
		<-done
		if life.Err() != nil {
			return
		}
		timer := time.NewTimer(delay)
		select {
		case <-life.Done():
		case <-timer.C:
		}
		timer.Stop()
		discard()
	}
}
