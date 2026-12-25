package rtccall

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/callvideo"
)

// Opt in with VIDEO_TEST_SERVER pointing to the LiveKit test binary.
// No homeserver, WhatsApp, real users or credentials are involved.
func TestLocalVideoSFU(t *testing.T) {
	silenceSDK()
	binary := os.Getenv("VIDEO_TEST_SERVER")
	if binary == "" {
		t.Skip("VIDEO_TEST_SERVER unset")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	// Bind media as well as signalling to loopback. Container IPv6
	// addresses can still be tentative while the server starts.
	const config = `
port: 19880
bind_addresses: [127.0.0.1]
rtc:
  node_ip: 127.0.0.1
  enable_loopback_candidate: true
  ips:
    includes: [127.0.0.1/32]
`
	server := exec.CommandContext(ctx, binary, "--dev", "--config-body", config)
	server.Env = []string{}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Process.Kill(); _ = server.Wait() }()
	for i := 0; ; i++ {
		c, err := net.DialTimeout("tcp", "127.0.0.1:19880", time.Second)
		if err == nil {
			c.Close()
			break
		}
		if i == 50 {
			t.Fatal("test SFU did not start")
		}
		time.Sleep(100 * time.Millisecond)
	}
	join := func(name string) *lk.Room {
		r, err := lk.ConnectToRoom("ws://127.0.0.1:19880", lk.ConnectInfo{APIKey: "devkey", APISecret: "secret", ParticipantIdentity: name, RoomName: "synthetic"}, &lk.RoomCallback{}, lk.WithAutoSubscribe(false), lk.WithLogger(sdkLogger(zerolog.Nop())))
		if err != nil {
			t.Fatal("local SFU join failed")
		}
		return r
	}
	bridge, element := join("bridge"), join("element")
	defer bridge.Disconnect()
	defer element.Disconnect()
	ctx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	opts := callmedia.VideoOptions{Height: 480, MaxEncoders: 2}
	a := leg{k: &call{life: ctx, sfu: &sfuConn{room: bridge}, videoIdentities: map[string]bool{"element": true}, log: zerolog.Nop()}}
	b := cameras{room: element, allowed: func(s string) bool { return s == "bridge" }, log: zerolog.Nop(), opts: opts}
	fromWA, toWA, toElement := callmedia.NewVideoStream(), callmedia.NewVideoStream(), callmedia.NewVideoStream()
	wg.Go(func() { a.RunVideo(ctx, toWA, fromWA, opts) })
	wg.Go(func() { b.receive(ctx, toElement) })
	vp8, err := lk.NewLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := element.LocalParticipant.PublishTrack(vp8, &lk.TrackPublicationOptions{Name: "synthetic", Source: livekit.TrackSource_CAMERA, VideoWidth: 320, VideoHeight: 240})
	if err != nil {
		t.Fatal(err)
	}
	data := cameraSample(t, true)
	var h callvideo.H264
	frame := h.Frame(cameraSample(t, false), time.Second/30, 1)
	var gotWA, gotElement bool
	ticker := time.NewTicker(time.Second / 30)
	defer ticker.Stop()
	for cycle := range 2 {
		if cycle > 0 {
			pub.SetMuted(false)
		}
		for !gotWA || !gotElement {
			select {
			case <-ctx.Done():
				t.Fatalf("video to WhatsApp %t to Element %t", gotWA, gotElement)
			case <-ticker.C:
				fromWA.Push(frame)
				if err := vp8.WriteSample(media.Sample{Data: data, Duration: time.Second / 30}, nil); err != nil {
					t.Fatal(err)
				}
			case f := <-toWA.Frames():
				if f.Key {
					verifyVideo(t, f.Data)
					gotWA = true
				}
			case f := <-toElement.Frames():
				if f.Key {
					verifyVideo(t, f.Data)
					// The picture was sent a quarter turn off.
					if w, h := videoSize(t, f.Data); w >= h {
						t.Fatalf("Element got a sideways %dx%d picture", w, h)
					}
					gotElement = true
				}
			}
		}
		pub.SetMuted(true)
		fromWA.Push(callmedia.VideoFrame{Off: true})
		for gotWA || gotElement {
			select {
			case <-ctx.Done():
				t.Fatalf("missing mute to WhatsApp %t to Element %t", gotWA, gotElement)
			case f := <-toWA.Frames():
				if f.Off {
					gotWA = false
				}
			case f := <-toElement.Frames():
				if f.Off {
					gotElement = false
				}
			}
		}
	}
}

func videoSize(t *testing.T, data []byte) (w, h int) {
	t.Helper()
	cmd := exec.Command("ffprobe", "-loglevel", "error", "-f", "h264", "-show_entries", "stream=width,height", "-of", "csv=p=0", "-")
	cmd.Stdin = bytes.NewReader(data)
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fmt.Sscanf(string(out), "%d,%d", &w, &h); err != nil {
		t.Fatal(err)
	}
	return
}

func verifyVideo(t *testing.T, data []byte) {
	t.Helper()
	cmd := exec.Command("ffmpeg", "-loglevel", "error", "-xerror", "-f", "h264", "-i", "-", "-f", "null", "-")
	cmd.Stdin = bytes.NewReader(data)
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
