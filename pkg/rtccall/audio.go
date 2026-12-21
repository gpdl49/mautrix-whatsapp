package rtccall

import (
	"context"
	"io"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const (
	frameTime = 20 * time.Millisecond
	// maxLag is how far a clock may fall behind before it skips ahead rather
	// than catching up with a burst.
	maxLag = 100 * time.Millisecond

	sendMax   = 5 // frames queued towards Matrix before the oldest is dropped
	sendPrime = 2 // frames wanted before sending resumes after running dry
)

// receiver mixes the target's audio tracks. A user may join from several
// devices, and all of them can be heard.
type receiver struct {
	readMu sync.Mutex // one reader paces at a time
	due    time.Time

	mu     sync.Mutex
	tracks map[string]*heardTrack // by track SID
}

type heardTrack struct {
	identity string
	allowed  bool
	jitter   *jitterBuffer
}

func newReceiver() *receiver { return &receiver{tracks: map[string]*heardTrack{}} }

func (r *receiver) add(sid, identity string) (*heardTrack, error) {
	jitter, err := newJitterBuffer()
	if err != nil {
		return nil, err
	}
	t := &heardTrack{identity: identity, jitter: jitter}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tracks[sid] = t
	return t, nil
}

func (r *receiver) remove(sid string, t *heardTrack) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tracks[sid] == t {
		delete(r.tracks, sid)
	}
}

// allow limits what is heard to the given LiveKit identities.
func (r *receiver) allow(identities map[string]bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, t := range r.tracks {
		t.allowed = identities[t.identity]
	}
}

func (r *receiver) read(ctx context.Context, done <-chan struct{}) ([]float32, error) {
	r.readMu.Lock()
	defer r.readMu.Unlock()
	now := time.Now()
	if r.due.IsZero() || now.Sub(r.due) > maxLag {
		r.due = now
	}
	timer := time.NewTimer(r.due.Sub(now))
	defer timer.Stop()
	select {
	case <-done:
		return nil, io.EOF
	default:
	}
	select {
	case <-done:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}
	r.due = r.due.Add(frameTime)
	return r.frame(time.Now()), nil
}

func (r *receiver) frame(now time.Time) []float32 {
	out := make([]float32, callmedia.FrameSamples)
	r.mu.Lock()
	tracks := make([]*heardTrack, 0, len(r.tracks))
	for _, t := range r.tracks {
		if t.allowed {
			tracks = append(tracks, t)
		}
	}
	r.mu.Unlock()
	for _, t := range tracks {
		t.jitter.mix(out, now)
	}
	for i, s := range out {
		out[i] = max(-1, min(1, s))
	}
	return out
}

// sendQueue holds audio on its way to Matrix.
type sendQueue struct {
	mu     sync.Mutex
	frames [][]float32
	primed bool
}

func (q *sendQueue) push(frame []float32) {
	f := append([]float32(nil), frame...)
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.frames) >= sendMax {
		copy(q.frames, q.frames[1:])
		q.frames = q.frames[:len(q.frames)-1]
	}
	q.frames = append(q.frames, f)
}

// pop returns the next frame to send, or nil for silence.
func (q *sendQueue) pop() []float32 {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.frames) == 0 {
		q.primed = false
	} else if len(q.frames) >= sendPrime {
		q.primed = true
	}
	if !q.primed {
		return nil
	}
	f := q.frames[0]
	copy(q.frames, q.frames[1:])
	q.frames = q.frames[:len(q.frames)-1]
	return f
}

// sendLoop encodes a frame every 20 ms, silence if there is nothing to send,
// until ctx ends. Sending all the time keeps the publication alive and lets a
// muted user's client show that it is connected.
func (q *sendQueue) sendLoop(ctx context.Context, send func(packet []byte)) error {
	enc, err := newEncoder()
	if err != nil {
		return err
	}
	silence := make([]float32, callmedia.FrameSamples)
	due := time.Now()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
		frame := q.pop()
		if frame == nil {
			frame = silence
		}
		packet, err := enc.encode(frame)
		if err != nil {
			// Start over with a clean encoder, dropping this frame.
			if enc, err = newEncoder(); err != nil {
				return err
			}
		} else {
			send(packet)
		}
		due = due.Add(frameTime)
		if now := time.Now(); now.Sub(due) > maxLag {
			due = now
		}
		timer.Reset(time.Until(due))
	}
}
