package connector

import (
	"context"
	"sync"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func (r *callBridgeRun) enableVideo() {
	if v, ok := r.wa.(callmedia.VideoCaller); ok && r.cfg.Video {
		if _, ok := r.mx.(callmedia.VideoRinger); ok {
			v.EnableVideo()
		}
	}
}

func (c *bridgedCall) ringMatrix(ctx context.Context) (callmedia.MatrixCall, error) {
	if v, ok := c.run.mx.(callmedia.VideoRinger); ok && c.allowsVideo() {
		return v.RingVideo(ctx, c.room, c.video)
	}
	return c.run.mx.Ring(ctx, c.room)
}

func (c *bridgedCall) answerWA(ctx context.Context) (callmedia.Leg, error) {
	if v, ok := c.offer.(callmedia.VideoOffer); ok && c.video && c.hasMatrixVideo() {
		return v.AnswerVideo(ctx)
	}
	return c.offer.Answer(ctx)
}

func (c *bridgedCall) placeWA(ctx context.Context) (callmedia.OutgoingCall, error) {
	if v, ok := c.run.wa.(callmedia.VideoCaller); ok && c.video && c.hasMatrixVideo() {
		return v.PlaceVideo(ctx, c.peer)
	}
	return c.run.wa.Place(ctx, c.peer)
}

func (c *bridgedCall) hasMatrixVideo() bool {
	_, ok := c.matrix.(callmedia.VideoLeg)
	return ok && c.allowsVideo()
}

// Group call handles embed the 1:1 ones and so also have the video methods.
// Never use those: they skip the bookkeeping that makes us leave the group call.
func (c *bridgedCall) allowsVideo() bool {
	_, group := groupJID(c.peer)
	return c.run.cfg.Video && !group
}

func (c *bridgedCall) startVideo(ctx context.Context) func() {
	mx, mok := c.matrix.(callmedia.VideoLeg)
	wa, wok := c.whatsapp.(callmedia.VideoLeg)
	if !c.allowsVideo() || !mok || !wok {
		return func() {}
	}
	opts := callmedia.VideoOptions{MaxEncoders: c.run.cfg.VideoEncoders, Height: c.run.cfg.VideoHeight}
	ctx, cancel := context.WithCancel(ctx)
	fromWA, fromMX := callmedia.NewVideoStream(), callmedia.NewVideoStream()
	var wg sync.WaitGroup
	run := func(leg callmedia.VideoLeg, from, to *callmedia.VideoStream) {
		defer cancel()
		defer func() {
			if recover() != nil {
				c.log.Warn().Msg("Video worker failed, continuing with audio")
			}
		}()
		leg.RunVideo(ctx, from, to, opts)
	}
	wg.Go(func() { run(mx, fromMX, fromWA) })
	wg.Go(func() { run(wa, fromWA, fromMX) })
	return func() { cancel(); wg.Wait() }
}
