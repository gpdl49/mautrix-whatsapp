//go:build rtccall_e2e

package connector

import (
	"bytes"
	"context"
	"os/exec"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func TestE2EVideoCallBridge(t *testing.T) { testCallBridgeE2E(t, true) }

func syntheticCamera(t *testing.T) []byte {
	t.Helper()
	data, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=320x240", "-frames:v", "1", "-c:v", "libx264", "-profile:v", "baseline", "-f", "h264", "-").Output()
	mustCall(t, err)
	return data
}

func (f *toneCalls) EnableVideo() {}
func (f *toneCalls) PlaceVideo(ctx context.Context, peer string) (callmedia.OutgoingCall, error) {
	return f.Place(ctx, peer)
}
func (c *toneCall) AnswerVideo(ctx context.Context) (callmedia.Leg, error) { return c.Answer(ctx) }

func (c *toneCall) RunVideo(ctx context.Context, from, to *callmedia.VideoStream, _ callmedia.VideoOptions) {
	tick := time.NewTicker(time.Second / 15)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			from.Push(callmedia.VideoFrame{Data: c.video, Key: true, Duration: time.Second / 15})
		case frame := <-to.Frames():
			if frame.Key {
				select {
				case c.received <- frame.Data:
				default:
				}
			}
		}
	}
}

func verifyCameras(t *testing.T, b *e2eBrowser, c *toneCall) {
	t.Helper()
	stats := b.do("video", nil)
	t.Logf("Browser sent %d %s pictures and decoded %d", stats.Sent, stats.Codec, stats.Decoded)
	if stats.Sent < 2 || stats.Decoded < 2 {
		t.Error("missing browser video")
	}
	select {
	case au := <-c.received:
		cmd := exec.Command("ffmpeg", "-loglevel", "error", "-xerror", "-f", "h264", "-i", "-", "-f", "null", "-")
		cmd.Stdin = bytes.NewReader(au)
		mustCall(t, cmd.Run())
	case <-time.After(2 * time.Second):
		t.Error("no H.264 keyframe reached the fake phone")
	}
}
