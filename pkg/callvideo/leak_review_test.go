package callvideo

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// reviewChildren lists child processes, or reports that it cannot (pgrep is
// blocked in some sandboxes; it exits 1 without output when there are none).
func reviewChildren() (kids string, ok bool) {
	var stderr strings.Builder
	cmd := exec.Command("pgrep", "-P", fmt.Sprint(os.Getpid()))
	cmd.Stderr = &stderr
	out, _ := cmd.Output()
	return strings.TrimSpace(string(out)), stderr.Len() == 0
}

// Cancelling at any moment, including while FFmpeg starts, leaves no child
// process, no goroutine and no encoder reservation. Both converters.
func TestReviewNoLeakOnCancel(t *testing.T) {
	h264 := reviewCamera(t, "640x480")
	vp8 := sample(t, "640x480")
	opts := callmedia.VideoOptions{MaxEncoders: 4, Height: 480}
	before := runtime.NumGoroutine()
	for i := range 24 {
		src, dst := callmedia.NewVideoStream(), callmedia.NewVideoStream()
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() {
			if i%2 == 0 {
				Upright(ctx, src, dst, opts, zerolog.Nop())
			} else {
				ConvertVP8(ctx, src, dst, opts, zerolog.Nop())
			}
		})
		wg.Go(func() {
			tick := time.NewTicker(time.Second / 60)
			defer tick.Stop()
			for n := 0; ; n++ {
				select {
				case <-ctx.Done():
					return
				case <-dst.Frames():
				case <-tick.C:
					if i%2 == 0 {
						src.Push(h264[n%len(h264)])
					} else {
						src.Push(callmedia.VideoFrame{Data: vp8[min(n, 1+n%2)], Key: n == 0, Duration: time.Second / 30})
					}
				}
			}
		})
		time.Sleep(time.Duration(10+i*25) * time.Millisecond)
		cancel()
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: converter did not return after cancel", i)
		}
		if n := active.Load(); n != 0 {
			t.Fatalf("round %d: %d encoders still reserved", i, n)
		}
		if kids, ok := reviewChildren(); !ok && i == 0 {
			t.Log("pgrep cannot list processes here, child processes are not checked")
		} else if kids != "" {
			t.Fatalf("round %d: child processes left: %s", i, kids)
		}
	}
	time.Sleep(200 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+2 {
		buf := make([]byte, 1<<16)
		t.Fatalf("goroutines: %d before, %d after\n%s", before, after, buf[:runtime.Stack(buf, true)])
	}
}
