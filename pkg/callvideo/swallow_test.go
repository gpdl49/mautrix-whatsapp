package callvideo

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// phoneCamera is a phone-like stream: baseline, no reordering, one keyframe a
// second, one access unit a picture.
func phoneCamera(t testing.TB, size string, extra ...string) []callmedia.VideoFrame {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	args := append([]string{"-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=" + size + ":rate=30",
		"-frames:v", "30", "-pix_fmt", "yuv420p", "-c:v", "libx264", "-profile:v", "baseline", "-bf", "0", "-g", "30",
		"-preset", "ultrafast", "-tune", "zerolatency"}, extra...)
	args = append(args, "-x264-params", "repeat-headers=1:aud=1", "-f", "h264", "-")
	raw, err := exec.Command("ffmpeg", args...).Output()
	if err != nil {
		t.Fatal(err)
	}
	var h H264
	var frames []callmedia.VideoFrame
	aud := []byte{0, 0, 0, 1, 9}
	for _, au := range bytes.Split(raw, aud)[1:] {
		f := h.Frame(append(bytes.Clone(aud), au...), time.Second/30, 1)
		if len(f.Data) == 0 {
			t.Fatal("bad test picture")
		}
		frames = append(frames, f)
	}
	if len(frames) != 30 || !frames[0].Key || frames[1].Key {
		t.Fatalf("bad test stream: %d pictures", len(frames))
	}
	return frames
}

// A picture that FFmpeg cannot decode produces no output, and Upright never
// learns: its count of pictures inside the encoder only goes down when one
// comes out. After eight such pictures since the encoder started, the count
// alone reaches maxInside, Upright stops feeding a healthy encoder, calls it
// stalled, and shows the camera sideways for the backoff time.
func TestSwallowedPicturesAreNotAStall(t *testing.T) {
	frames := phoneCamera(t, "640x480")
	src, dst := callmedia.NewVideoStream(), callmedia.NewVideoStream()
	var logs bytes.Buffer
	var logMu sync.Mutex
	log := zerolog.New(zerolog.SyncWriter(lockedWriter{&logMu, &logs})).Level(zerolog.DebugLevel)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { Upright(ctx, src, dst, callmedia.VideoOptions{MaxEncoders: 1 << 20, Height: 480}, log) })
	defer func() { cancel(); wg.Wait() }()

	tick := time.NewTicker(time.Second / 30)
	defer tick.Stop()
	sent, bad, turned, sideways := 0, 0, 0, 0
	// 12 seconds of camera. One picture in thirty arrives damaged: its slice
	// is cut off after the header, as after an undetected loss.
	for sent < 360 {
		select {
		case <-src.Requests():
		case f := <-dst.Frames():
			if f.Off {
				continue
			}
			if isPassthrough(frames, f) {
				sideways++
			} else {
				turned++
			}
		case <-tick.C:
			f := frames[sent%len(frames)]
			f.Data = bytes.Clone(f.Data)
			if !noDamage && sent%len(frames) == 17 {
				f.Data = damage(f.Data)
				bad++
			}
			src.Push(f)
			sent++
		}
	}
	logMu.Lock()
	out := logs.String()
	logMu.Unlock()
	t.Logf("sent %d (%d damaged), turned %d, sideways %d", sent, bad, turned, sideways)
	t.Logf("warnings:\n%s", out)
	if strings.Contains(out, "Could not rotate") || sideways > 0 {
		t.Fatalf("a healthy encoder was declared failed after %d damaged pictures; %d pictures were shown sideways", bad, sideways)
	}
}

var noDamage = os.Getenv("CALLVIDEO_NO_DAMAGE") != ""

type lockedWriter struct {
	mu *sync.Mutex
	b  *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func isPassthrough(frames []callmedia.VideoFrame, f callmedia.VideoFrame) bool {
	for _, in := range frames {
		if bytes.Equal(in.Data, f.Data) {
			return true
		}
	}
	return false
}

// damage keeps the access unit delimiter and the first bytes of the first
// slice. It still passes H264.Frame, as it has a picture NAL.
func damage(au []byte) []byte {
	units := rtp.SplitAnnexB(au)
	out := appendNAL(nil, units[0])
	return appendNAL(out, units[1][:min(len(units[1]), 3)])
}

// FLV milliseconds map back to the IVF picture index exactly.
func TestPictureIndex(t *testing.T) {
	for i := range uint64(1 << 20) {
		ms := uint32((i*1000 + ivfRate/2) / ivfRate) // as FFmpeg rounds
		if got := pictureIndex(ms); got != i {
			t.Fatalf("picture %d at %d ms read back as %d", i, ms, got)
		}
	}
}
