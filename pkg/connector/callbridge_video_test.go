package connector

import (
	"context"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

type cameraLeg struct {
	*fakeCallLeg
	video func(context.Context, *callmedia.VideoStream, *callmedia.VideoStream, callmedia.VideoOptions)
}

func (l cameraLeg) RunVideo(ctx context.Context, from, to *callmedia.VideoStream, opt callmedia.VideoOptions) {
	l.video(ctx, from, to, opt)
}

func TestVideoFailureIsIndependent(t *testing.T) {
	var cfg Config
	mustCall(t, cfg.postProcessCalls())
	if cfg.CallBridge.Video || cfg.CallBridge.VideoHeight != 480 || cfg.CallBridge.VideoEncoders != 2 {
		t.Fatal("bad defaults")
	}
	a, b := fakeLeg(), fakeLeg()
	seen := make(chan bool, 1)
	c := &bridgedCall{run: &callBridgeRun{cfg: cfg.CallBridge}}
	c.matrix = cameraLeg{a, func(ctx context.Context, from, to *callmedia.VideoStream, opt callmedia.VideoOptions) {
		from.Push(callmedia.VideoFrame{Data: []byte{1}, Key: true})
		<-ctx.Done()
	}}
	c.whatsapp = cameraLeg{b, func(ctx context.Context, from, to *callmedia.VideoStream, opt callmedia.VideoOptions) {
		select {
		case <-ctx.Done():
			return
		case f := <-to.Frames():
			seen <- f.Key
		}
		panic("video only")
	}}
	c.startVideo(t.Context())()
	if len(seen) != 0 {
		t.Fatal("video active by default")
	}
	c.run.cfg.Video = true
	stop := c.startVideo(t.Context())
	if !receiveCall(t, seen) {
		t.Fatal("no video")
	}
	stop()
	done := make(chan bool)
	go func() { pumpCallAudio(t.Context(), a, b); close(done) }()
	a.input <- make([]float32, callmedia.FrameSamples)
	receiveCall(t, b.output)
	close(a.done)
	receiveCall(t, done)
}
