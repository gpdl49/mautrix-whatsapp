package wacall

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	mc "github.com/purpshell/meowcaller"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const (
	samples  = callmedia.FrameSamples
	interval = samples * time.Second / callmedia.SampleRate
)

// A pair of 60 ms frames absorbs the library's initial playout burst.
// The queue owns all samples. Even a partial packet counts towards the cap.
type pcm struct {
	mu      sync.Mutex
	data    [2 * mc.FrameSamples]float32
	n       int
	dropped atomic.Uint64
}

func (p *pcm) push(frame []float32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if extra := p.n + len(frame) - len(p.data); extra > 0 {
		p.dropped.Add(uint64(extra))
		if extra > p.n {
			frame = frame[extra-p.n:]
			p.n = 0
		} else {
			p.n = copy(p.data[:], p.data[extra:p.n])
		}
	}
	p.n += copy(p.data[p.n:], frame)
}

func (p *pcm) pop(size int) []float32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	frame := make([]float32, size)
	n := copy(frame, p.data[:p.n])
	p.n = copy(p.data[:], p.data[n:p.n])
	return frame
}

// meowcaller pulls a frame on its own 60 ms clock, even before the peer
// accepts. Never wait for Matrix or expose pre-answer audio.
type source struct{ c *call }

func (s source) ReadFrame() ([]float32, error) {
	if s.c.ctx.Err() != nil {
		return nil, io.EOF
	}
	return s.c.out.pop(mc.FrameSamples), nil
}
func (source) Close() error { return nil }

func (c *call) receive(frame []float32) {
	if c.ctx.Err() != nil {
		return
	}
	c.in.push(frame)
	c.samplesIn.Add(uint64(len(frame)))
	for _, v := range frame {
		if v > 0.001 || v < -0.001 {
			c.audible.Add(1)
			break
		}
	}
}

func (c *call) ReadFrame(ctx context.Context) ([]float32, error) {
	select {
	case <-c.done:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ticker.C:
	}
	if c.ctx.Err() != nil {
		return nil, io.EOF
	}
	return c.in.pop(samples), nil
}

func (c *call) WriteFrame(frame []float32) error {
	if c.ctx.Err() != nil {
		return io.EOF
	}
	if len(frame) != samples {
		return errors.New("wacall: expected 320 samples")
	}
	c.out.push(frame)
	c.framesOut.Add(1)
	return nil
}
