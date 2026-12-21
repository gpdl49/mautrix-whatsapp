package callmedia

import (
	"context"
	"sync"
	"time"
)

// These optional interfaces leave callers of the audio API unchanged.
type VideoCaller interface {
	EnableVideo() // advertise the decoder in preaccept on video offers
	PlaceVideo(context.Context, string) (OutgoingCall, error)
}
type VideoOffer interface {
	AnswerVideo(context.Context) (Leg, error)
}
type VideoRinger interface {
	// initial is false for audio calls which may acquire a camera later.
	RingVideo(ctx context.Context, req RingRequest, initial bool) (MatrixCall, error)
}
type VideoLeg interface {
	// RunVideo runs once, after audio connects. Video errors never end audio.
	RunVideo(ctx context.Context, fromRemote, toRemote *VideoStream, opts VideoOptions)
}
type VideoOptions struct {
	MaxEncoders int
	Height      int
}

// VideoFrame transfers ownership of a complete Annex-B access unit between
// legs. The Matrix adapter also queues VP8 pictures privately before conversion.
// Off clears queued pictures immediately. Orientation is clockwise quarter turns.
type VideoFrame struct {
	Data        []byte
	Duration    time.Duration
	Orientation uint8
	Key, Off    bool
}

const MaxVideoBytes = 1 << 20

// VideoStream carries frames one way and coalesced keyframe requests back.
// After loss, queue only a fresh decoder entry point. Never block an audio
// or network callback. Channels live as long as both legs and never close.
type VideoStream struct {
	frames      chan VideoFrame
	requests    chan struct{}
	mu          sync.Mutex
	needKey     bool
	lastRequest time.Time
}

func NewVideoStream() *VideoStream {
	return &VideoStream{frames: make(chan VideoFrame, 3), requests: make(chan struct{}, 1), needKey: true}
}

func (s *VideoStream) Frames() <-chan VideoFrame { return s.frames }

func (s *VideoStream) Requests() <-chan struct{} { return s.requests }

func (s *VideoStream) RequestKeyframe() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.request()
}

func (s *VideoStream) request() {
	if time.Since(s.lastRequest) < 300*time.Millisecond {
		return
	}
	select {
	case s.requests <- struct{}{}:
		s.lastRequest = time.Now()
	default:
	}
}

func (s *VideoStream) Push(f VideoFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	invalid := len(f.Data) == 0 || len(f.Data) > MaxVideoBytes
	if f.Off || invalid || len(s.frames) == cap(s.frames) {
		s.clear()
	}
	if f.Off {
		s.frames <- VideoFrame{Off: true}
		return
	}
	if invalid || s.needKey && !f.Key {
		s.request()
		return
	}
	s.needKey = false
	s.frames <- f
}

// Discard invalidates the reference chain after loss or backpressure.
func (s *VideoStream) Discard() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clear()
	s.request()
}

func (s *VideoStream) clear() {
	s.needKey = true
	for {
		select {
		case <-s.frames:
		default:
			return
		}
	}
}
