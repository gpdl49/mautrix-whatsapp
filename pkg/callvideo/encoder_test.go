package callvideo

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func sample(t *testing.T, size string) [][]byte {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	raw, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size="+size+":rate=30", "-frames:v", "3", "-c:v", "libvpx", "-deadline", "realtime", "-f", "ivf", "pipe:1").Output()
	if err != nil {
		t.Fatal(err)
	}
	var frames [][]byte
	for raw = raw[32:]; len(raw) > 0; {
		n := binary.LittleEndian.Uint32(raw)
		frames = append(frames, raw[12:12+n])
		raw = raw[12+n:]
	}
	return frames
}

func TestEncoderChangeSize(t *testing.T) {
	var e, second, third Encoder
	defer e.Close()
	defer second.Close()
	defer third.Close()
	opts := callmedia.VideoOptions{MaxEncoders: 2, Height: 480}
	var previous []byte
	var h H264
	for _, size := range []string{"1280x720", "320x240", "240x320"} {
		frames := sample(t, size)
		var stream bytes.Buffer
		for i, f := range frames {
			au, err := e.Encode(t.Context(), f, opts)
			if err != nil {
				t.Fatal(size, i, err)
			}
			frame := h.Frame(au, time.Second/30, 3)
			if len(frame.Data) == 0 || frame.Orientation != 3 {
				t.Fatal("bad sample")
			}
			if i == 0 {
				if !frame.Key || bytes.Equal(previous, h.sps) || !bytes.Equal(au, frame.Data) {
					t.Fatal("missing IDR or fresh in-band parameter sets")
				}
				previous = h.sps
				if _, err := second.Encode(t.Context(), f, opts); err != nil {
					t.Fatal(err)
				}
				if _, err := third.Encode(t.Context(), f, opts); !errors.Is(err, ErrLimit) {
					t.Fatal(err)
				}
			}
			stream.Write(frame.Data)
		}
		cmd := exec.Command("ffmpeg", "-loglevel", "error", "-xerror", "-f", "h264", "-i", "pipe:0", "-f", "null", "-")
		cmd.Stdin = &stream
		if err := cmd.Run(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMalformed(t *testing.T) {
	for _, data := range [][]byte{nil, make([]byte, 9), {0x10, 0, 0, 0x9d, 1, 0x2a, 255, 255, 255, 255}} {
		if _, err := vp8Size(data); err == nil {
			t.Fatal("bad dimensions")
		}
	}
	if _, err := readAVC(bytes.NewReader([]byte{9, 255, 255, 255, 0, 0, 0, 0, 0, 0, 0})); err == nil {
		t.Fatal("oversize tag")
	}
}

func TestParameterRecovery(t *testing.T) {
	var h H264
	h.Frame(appendNAL(appendNAL(nil, []byte{7, 1}), []byte{8, 1}), 0, 0)
	got := h.Frame(appendNAL(nil, []byte{5, 1}), 0, 0)
	if !got.Key || len(rtp.SplitAnnexB(got.Data)) != 3 {
		t.Fatal("missing parameter sets")
	}
}

func TestOrientationSEI(t *testing.T) {
	var e Encoder
	defer e.Close()
	data, err := e.Encode(t.Context(), sample(t, "320x240")[0], callmedia.VideoOptions{MaxEncoders: 2, Height: 480})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := exec.LookPath("ffprobe"); err != nil {
		t.Skip("ffprobe unavailable")
	}
	for i, want := range []string{"-90", "-180", "90"} {
		cmd := exec.Command("ffprobe", "-loglevel", "error", "-f", "h264", "-show_frames", "-show_entries", "frame_side_data=rotation", "-of", "default=nw=1", "-")
		cmd.Stdin = bytes.NewReader(WithOrientation(data, uint8(i+1)))
		info, err := cmd.Output()
		if err != nil || !bytes.Contains(info, []byte("rotation="+want)) {
			t.Fatalf("orientation %d %s %v", i+1, info, err)
		}
	}
}

func TestEncoderExhaustion(t *testing.T) {
	opts := callmedia.VideoOptions{MaxEncoders: 1, Height: 480}
	frames := sample(t, "320x240")
	var first Encoder
	defer first.Close()
	if _, err := first.Encode(t.Context(), frames[0], opts); err != nil {
		t.Fatal(err)
	}
	src, dst := callmedia.NewVideoStream(), callmedia.NewVideoStream()
	src.Push(callmedia.VideoFrame{Key: true, Data: frames[0]})
	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ConvertVP8(ctx, src, dst, opts, zerolog.New(&logs))
	if ctx.Err() != nil || len(dst.Frames()) != 1 || !(<-dst.Frames()).Off || !strings.Contains(logs.String(), "continuing with audio and incoming video") {
		t.Fatal("second camera did not stop with a warning")
	}
	if _, err := first.Encode(t.Context(), frames[1], opts); err != nil {
		t.Fatal("existing encoder interrupted", err)
	}
}
