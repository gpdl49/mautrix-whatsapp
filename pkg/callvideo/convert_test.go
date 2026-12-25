package callvideo

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// slowStart puts an FFmpeg in PATH that takes a while to start, as it does on
// the production host.
func slowStart(t *testing.T, delay string) {
	t.Helper()
	real, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg unavailable")
	}
	dir := t.TempDir()
	script := "#!/bin/sh\n/bin/sleep " + delay + "\nexec " + real + " \"$@\"\n"
	if err = os.WriteFile(dir+"/ffmpeg", []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

// A live camera answers a keyframe request with a new keyframe, and keeps
// sending while the encoder starts.
func TestSlowEncoderStart(t *testing.T) {
	frames := sample(t, "640x480")
	slowStart(t, "0.25")
	src, dst := callmedia.NewVideoStream(), callmedia.NewVideoStream()
	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	done := make(chan struct{})
	wg.Go(func() {
		defer close(done)
		ConvertVP8(ctx, src, dst, callmedia.VideoOptions{MaxEncoders: 1 << 20, Height: 480}, zerolog.New(&logs))
	})
	tick := time.NewTicker(time.Second / 30)
	defer tick.Stop()
	next, got, keys := 0, 0, 0
	for got < 45 {
		select {
		case <-ctx.Done():
			t.Fatalf("only %d pictures", got)
		case <-src.Requests():
			next = 0
		case <-tick.C:
			src.Push(callmedia.VideoFrame{Data: frames[next], Key: next == 0, Duration: time.Second / 30})
			next = max(1, (next+1)%len(frames))
		case f := <-dst.Frames():
			if f.Off {
				<-done
				t.Fatalf("converter gave up after %d pictures: %s", got, strings.TrimSpace(logs.String()))
			}
			got++
			if f.Key {
				keys++
			}
			// The phone may ask for a keyframe at any time.
			if got%15 == 0 {
				dst.RequestKeyframe()
			}
		}
	}
	if keys == 0 {
		t.Fatal("no keyframe")
	}
}

// quadrants is white in one corner of a landscape picture and black elsewhere,
// as a phone would send it.
func quadrants(t *testing.T, size, corner, profile, format string) []callmedia.VideoFrame {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	raw, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "color=black:size="+size+":rate=30,drawbox="+corner+":w=iw/2:h=ih/2:color=white:t=fill",
		"-frames:v", "12", "-pix_fmt", format, "-c:v", "libx264", "-profile:v", profile, "-bf", "0", "-g", "6", "-preset", "ultrafast", "-tune", "zerolatency",
		"-x264-params", "repeat-headers=1:aud=1:vui=0", "-f", "h264", "-").Output()
	if err != nil {
		t.Fatal(err)
	}
	var h H264
	var frames []callmedia.VideoFrame
	aud := []byte{0, 0, 0, 1, 9}
	for _, au := range bytes.Split(raw, aud)[1:] {
		f := h.Frame(append(bytes.Clone(aud), au...), time.Second/30, 0)
		if len(f.Data) == 0 {
			t.Fatal("bad test picture")
		}
		frames = append(frames, f)
	}
	if len(frames) != 12 || !frames[0].Key || frames[1].Key || !frames[6].Key {
		t.Fatal("bad test stream")
	}
	return frames
}

// picture decodes the last picture to its size and the brightness of the
// top left, top right, bottom left and bottom right quarters.
func picture(t *testing.T, stream []byte) (w, h int, bright [4]bool) {
	t.Helper()
	cmd := exec.Command("ffmpeg", "-loglevel", "error", "-xerror", "-f", "h264", "-i", "-", "-pix_fmt", "gray", "-c:v", "pgm", "-update", "1", "-f", "image2pipe", "-")
	cmd.Stdin = bytes.NewReader(stream)
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	out = out[bytes.LastIndex(out, []byte("P5\n")):]
	var depth int
	if _, err = fmt.Sscanf(string(out[:20]), "P5\n%d %d\n%d", &w, &h, &depth); err != nil {
		t.Fatal(err)
	}
	pix := out[len(out)-w*h:]
	for i, p := range [][2]int{{w / 4, h / 4}, {w * 3 / 4, h / 4}, {w / 4, h * 3 / 4}, {w * 3 / 4, h * 3 / 4}} {
		bright[i] = pix[p[1]*w+p[0]] > 128
	}
	return
}

func TestUprightPixels(t *testing.T) {
	// Full range and 4:4:4 colour must not stop the baseline encoder.
	for profile, format := range map[string]string{"baseline": "yuv420p", "high": "yuvj420p", "high444": "yuv444p"} {
		for _, test := range []struct {
			turn   uint8
			size   string
			w, h   int
			corner int
		}{
			// White starts top left and moves clockwise.
			{1, "640x480", 480, 640, 1}, {2, "640x480", 640, 480, 3}, {3, "640x480", 480, 640, 2},
			{1, "1280x720", 480, 852, 1},
		} {
			e := Encoder{h264: true, turn: test.turn}
			var stream []byte
			var h H264
			for i, f := range quadrants(t, test.size, "x=0:y=0", profile, format) {
				if _, err := e.Encode(t.Context(), f.Data, callmedia.VideoOptions{MaxEncoders: 1 << 20, Height: 480}); err != nil {
					t.Fatal(profile, test, i, err)
				}
				var au []byte
				select {
				case p := <-e.pictures:
					au = p.au
				case <-time.After(5 * time.Second):
					t.Fatal("picture held back", profile, i)
				}
				if f.Key != h.Frame(au, 0, 0).Key {
					t.Fatal("keyframe not kept", i)
				}
				stream = append(stream, au...)
			}
			e.Close()
			w, height, bright := picture(t, stream)
			var want [4]bool
			want[test.corner] = true
			if w != test.w || height != test.h || bright != want {
				t.Errorf("%s %+v: got %dx%d %v", profile, test, w, height, bright)
			}
		}
	}
}

func TestUpright(t *testing.T) {
	frames := quadrants(t, "640x480", "x=0:y=0", "baseline", "yuv420p")
	run := func(t *testing.T, opts callmedia.VideoOptions) (push func(int, uint8), next func() callmedia.VideoFrame, src *callmedia.VideoStream) {
		src, dst := callmedia.NewVideoStream(), callmedia.NewVideoStream()
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() { Upright(ctx, src, dst, opts, zerolog.Nop()) })
		t.Cleanup(func() { cancel(); wg.Wait() })
		return func(i int, turn uint8) {
				f := frames[i]
				f.Orientation = turn
				src.Push(f)
			}, func() callmedia.VideoFrame {
				select {
				case f := <-dst.Frames():
					return f
				case <-time.After(5 * time.Second):
					t.Fatal("no picture")
					panic("unreachable")
				}
			}, src
	}
	size := func(f callmedia.VideoFrame) int { w, _, _ := picture(t, f.Data); return w }

	t.Run("change", func(t *testing.T) {
		push, next, src := run(t, callmedia.VideoOptions{MaxEncoders: 1 << 20, Height: 480})
		push(0, 0)
		if f := next(); !bytes.Equal(f.Data, frames[0].Data) {
			t.Fatal("upright picture was changed")
		}
		for len(src.Requests()) > 0 {
			<-src.Requests()
		}
		time.Sleep(300 * time.Millisecond)
		// Turning the phone mid-stream waits for a keyframe, without a gap.
		push(1, 1)
		if f := next(); !bytes.Equal(f.Data, frames[1].Data) {
			t.Fatal("gap before the keyframe")
		}
		select {
		case <-src.Requests():
		case <-time.After(time.Second):
			t.Fatal("no keyframe requested")
		}
		push(6, 1)
		if f := next(); !f.Key || f.Orientation != 0 || size(f) != 480 {
			t.Fatal("picture not turned")
		}
		push(7, 1)
		if f := next(); f.Key || len(f.Data) == 0 {
			t.Fatal("bad picture after the keyframe")
		}
		push(0, 0)
		if f := next(); !bytes.Equal(f.Data, frames[0].Data) {
			t.Fatal("did not return to passthrough")
		}
		src.Push(callmedia.VideoFrame{Off: true})
		if !next().Off {
			t.Fatal("camera off was lost")
		}
	})
	t.Run("held pictures", func(t *testing.T) {
		// This stream allows reordering, so the decoder outputs late.
		raw, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=320x240", "-frames:v", "1", "-pix_fmt", "yuv420p", "-c:v", "libx264", "-f", "h264", "-").Output()
		if err != nil {
			t.Fatal(err)
		}
		_, next, src := run(t, callmedia.VideoOptions{MaxEncoders: 1 << 20, Height: 480})
		stop := make(chan struct{})
		var wg sync.WaitGroup
		defer func() { close(stop); wg.Wait() }()
		wg.Go(func() {
			tick := time.NewTicker(time.Second / 30)
			defer tick.Stop()
			var h H264
			for {
				select {
				case <-stop:
					return
				case <-tick.C:
					src.Push(h.Frame(bytes.Clone(raw), time.Second/30, 1))
				}
			}
		})
		for i := range 60 {
			if f := next(); size(f) != 240 {
				t.Fatal("sideways picture", i)
			}
		}
	})
	t.Run("no encoder", func(t *testing.T) {
		push, next, _ := run(t, callmedia.VideoOptions{MaxEncoders: 0, Height: 480})
		for i := range 3 {
			push(i, 1)
			if f := next(); !bytes.Equal(f.Data, frames[i].Data) {
				t.Fatal("picture lost without an encoder")
			}
		}
	})
}
