package rtccall

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lk "github.com/livekit/server-sdk-go/v2"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// A failed publish pauses the conversion, releasing its encoder, and is tried
// again on a keyframe after a growing delay, without ending the publisher.
func TestPublishRetriesWithBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var mu sync.Mutex
	var attempts []time.Time
	var pauses []time.Duration
	v := cameras{log: zerolog.Nop(), retry: 50 * time.Millisecond,
		publishTrack: func(*lk.LocalTrack, *lk.TrackPublicationOptions) (*lk.LocalTrackPublication, error) {
			mu.Lock()
			attempts = append(attempts, time.Now())
			n := len(attempts)
			mu.Unlock()
			if n == 3 {
				<-ctx.Done()
			}
			return nil, errors.New("signal timeout")
		}}
	stream := callmedia.NewVideoStream()
	done := make(chan struct{})
	go func() {
		defer close(done)
		v.publish(ctx, stream, func(d time.Duration) { mu.Lock(); pauses = append(pauses, d); mu.Unlock() })
	}()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		n := len(attempts)
		mu.Unlock()
		if n == 3 {
			break
		}
		select {
		case <-done:
			t.Fatalf("the publisher gave up after %d attempts", n)
		case <-deadline:
			t.Fatalf("only %d attempts", n)
		case <-tick.C:
			stream.Push(callmedia.VideoFrame{Data: []byte{0, 0, 0, 1, 0x65, 0x88}, Key: true, Duration: time.Second / 30})
		}
	}
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(pauses) != 2 || pauses[0] != 50*time.Millisecond || pauses[1] != 100*time.Millisecond {
		t.Fatalf("pauses %v", pauses)
	}
	for i := 1; i < len(attempts); i++ {
		if gap := attempts[i].Sub(attempts[i-1]); gap < pauses[i-1] {
			t.Errorf("attempt %d came %v after the last, before its %v delay", i+1, gap, pauses[i-1])
		}
	}
}

func TestPublishBackoffIsBounded(t *testing.T) {
	var v cameras
	if d := v.publishBackoff(1); d != publishRetry {
		t.Errorf("first delay %v", d)
	}
	if d := v.publishBackoff(100); d != maxPublishRetry {
		t.Errorf("delay after many failures %v", d)
	}
}

// A pause stops the conversion for the delay and starts it again.
func TestKeepConvertingPauses(t *testing.T) {
	life, cancel := context.WithCancel(t.Context())
	var running, starts, discards atomic.Int32
	pause := make(chan time.Duration, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		keepConverting(life, pause, func(ctx context.Context) {
			running.Add(1)
			starts.Add(1)
			<-ctx.Done()
			running.Add(-1)
		}, func() { discards.Add(1) })
	}()
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatal(what)
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitFor("did not start", func() bool { return running.Load() == 1 })
	pauser(pause)(200 * time.Millisecond)
	waitFor("did not stop", func() bool { return running.Load() == 0 })
	time.Sleep(100 * time.Millisecond)
	if starts.Load() != 1 {
		t.Fatal("restarted before the delay")
	}
	waitFor("did not restart", func() bool { return running.Load() == 1 && starts.Load() == 2 })
	if discards.Load() != 1 {
		t.Errorf("%d discards", discards.Load())
	}
	cancel()
	<-done
	if running.Load() != 0 {
		t.Error("still converting after the call")
	}
}
