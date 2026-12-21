package rtccall

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"os/exec"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/callvideo"
)

func cameraSample(t *testing.T, vp8 bool) []byte {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	codec, format := "libx264", "h264"
	if vp8 {
		codec, format = "libvpx", "ivf"
	}
	data, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=320x240", "-frames:v", "1", "-c:v", codec, "-f", format, "-").Output()
	if err != nil {
		t.Fatal(err)
	}
	if vp8 {
		return data[44 : 44+binary.LittleEndian.Uint32(data[32:])]
	}
	return data
}

func readCamera(t *testing.T, s *callmedia.VideoStream) callmedia.VideoFrame {
	t.Helper()
	select {
	case f := <-s.Frames():
		return f
	case <-time.After(2 * time.Second):
		t.Fatal("no camera sample")
		return callmedia.VideoFrame{}
	}
}

func TestCameraRTP(t *testing.T) {
	for _, vp8 := range []bool{false, true} {
		src := callmedia.NewVideoStream()
		a := cameraRTP{vp8: vp8, stream: src, cvo: 3}
		var pay rtp.Payloader = &codecs.H264Payloader{}
		if vp8 {
			pay = &codecs.VP8Payloader{EnablePictureID: true}
		}
		raw := cameraSample(t, vp8)
		packets := pay.Payload(500, raw)
		if len(packets) < 3 {
			t.Fatal("short sample")
		}
		seq := uint16(65534)
		send := func(ts uint32, drop bool) {
			for i, p := range packets {
				seq++
				if i == 1 && drop {
					continue
				}
				packet := &rtp.Packet{Header: rtp.Header{Timestamp: ts, SequenceNumber: seq, Marker: i == len(packets)-1}, Payload: p}
				if err := packet.SetExtension(3, []byte{0x0b}); err != nil {
					t.Fatal(err)
				}
				a.push(packet)
			}
		}
		send(90000, true)
		if len(src.Frames()) != 0 || len(src.Requests()) != 1 {
			t.Fatal("loss failed")
		}
		send(93000, false)
		dst := src
		if vp8 {
			dst = callmedia.NewVideoStream()
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				defer close(done)
				callvideo.ConvertVP8(ctx, src, dst, callmedia.VideoOptions{MaxEncoders: 2, Height: 480}, zerolog.Nop())
			}()
			defer func() { cancel(); <-done }()
		}
		f := readCamera(t, dst)
		if !f.Key || f.Off || f.Orientation != 3 {
			t.Fatal("decoder did not recover")
		}
		verifyVideo(t, f.Data)
	}
}

func TestEndlessFragments(t *testing.T) {
	s := callmedia.NewVideoStream()
	a := cameraRTP{stream: s}
	p := &rtp.Packet{Payload: make([]byte, 1300)}
	p.Payload[0] = 28
	p.Payload[1] = 128 | 5
	for i := range 1000 {
		p.SequenceNumber = uint16(i)
		a.push(p)
		p.Payload[1] = 5
	}
	if !a.bad || len(s.Requests()) != 1 || len(s.Frames()) != 0 {
		t.Fatal("unbounded FU-A")
	}
}

func TestVideoIntent(t *testing.T) {
	for _, want := range []string{"audio", "video"} {
		r := newRig(t)
		ring, err := r.c.RingVideo(t.Context(), callmedia.RingRequest{RoomID: testRoom, ParticipantMXID: testGhost, TargetMXID: testTarget}, want == "video")
		if err != nil {
			t.Fatal(err)
		}
		if err = ring.Cancel(t.Context()); err != nil {
			t.Fatal(err)
		}
		r.hs.mu.Lock()
		var member map[string]any
		err = json.Unmarshal(r.hs.first, &member)
		actual := r.hs.ring["m.call.intent"]
		r.hs.mu.Unlock()
		if err != nil || member["m.call.intent"] != want || actual != want {
			t.Fatalf("wrong membership or notification intent for %s", want)
		}
	}
}
