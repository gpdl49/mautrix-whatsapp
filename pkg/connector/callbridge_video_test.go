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
	if cfg.CallBridge.Video || cfg.CallBridge.VideoHeight != 480 || cfg.CallBridge.VideoEncoders != 4 {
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

type videoCalls struct {
	*fakeCalls
	enabled, placedVideo, answeredVideo, rangVideo, initial bool
}

func (f *videoCalls) EnableVideo() { f.enabled = true }
func (f *videoCalls) PlaceVideo(ctx context.Context, peer string) (callmedia.OutgoingCall, error) {
	f.placedVideo = true
	return f.Place(ctx, peer)
}
func (f *videoCalls) RingVideo(ctx context.Context, req callmedia.RingRequest, initial bool) (callmedia.MatrixCall, error) {
	f.rangVideo, f.initial = true, initial
	return videoRing{f.matrix}, nil
}

type videoRing struct{ *fakeRinging }

func (r videoRing) WaitAnswered(ctx context.Context) (callmedia.Leg, error) {
	l, err := r.fakeRinging.WaitAnswered(ctx)
	if err != nil {
		return nil, err
	}
	return cameraLeg{l.(*fakeCallLeg), func(ctx context.Context, _, _ *callmedia.VideoStream, _ callmedia.VideoOptions) { <-ctx.Done() }}, nil
}

type videoOffer struct {
	*fakeRinging
	calls *videoCalls
}

func (o videoOffer) AnswerVideo(ctx context.Context) (callmedia.Leg, error) {
	o.calls.answeredVideo = true
	return o.Answer(ctx)
}

func TestVideoRouting(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		enabled, incoming, video bool
	}{
		{"disabled", false, true, false},
		{"incoming", true, true, true},
		{"outgoing", true, false, true},
		{"audio", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &videoCalls{fakeCalls: testCalls(t, testCallStore(t), "one")}
			f.r.cfg.Video = tc.enabled
			f.r.wa, f.r.mx = f, f
			f.r.enableVideo()
			if tc.incoming {
				f.r.start("one", videoOffer{f.wa, f})
			} else {
				f.r.startDirect("one", nil, tc.video)
			}
			receiveCall(t, f.matrix.waiting)
			close(f.matrix.answer)
			receiveCall(t, f.wa.waiting)
			close(f.wa.answer)
			receiveCall(t, f.wa.leg.read)
			close(f.wa.leg.done)
			f.checkFinished(t)
			if f.enabled != tc.enabled || f.rangVideo != tc.enabled || f.initial != tc.video || f.placedVideo != (tc.video && !tc.incoming) || f.answeredVideo != (tc.video && tc.incoming) {
				t.Fatal("unexpected video negotiation")
			}
		})
	}
}
