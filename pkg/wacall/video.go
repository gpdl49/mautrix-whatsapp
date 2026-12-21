package wacall

import (
	"context"
	"sync"
	"time"

	mc "github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/callvideo"
)

func (l *client) EnableVideo() { l.mu.Lock(); l.videoOK = true; l.mu.Unlock() }

func (l *client) PlaceVideo(ctx context.Context, peer string) (callmedia.OutgoingCall, error) {
	return l.place(ctx, peer, true)
}

func (c *call) AnswerVideo(ctx context.Context) (callmedia.Leg, error) { return c.accept(ctx, true) }

// The relay owns the incoming AU only for the callback. H264.Frame
// normalizes the parameter sets and the channel owns its own copy.
type videoSink struct {
	mu          sync.Mutex
	stream      *callmedia.VideoStream
	h264        callvideo.H264
	orientation uint8
	perPacket   bool
	muted       bool
	last        time.Time
	log         zerolog.Logger
}

// SetOrientation takes the rotation sent with the picture itself. Once a phone
// sends that, the one in its video state messages no longer counts: it's
// optional there, and arrives separately from the pictures.
func (s *videoSink) SetOrientation(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.turn(uint8(n)&3, true)
}

func (s *videoSink) turn(n uint8, perPacket bool) {
	if s.perPacket && !perPacket {
		return
	}
	if s.orientation != n || s.perPacket != perPacket {
		s.log.Info().Uint8("quarter_turns", n).Bool("per_packet", perPacket).Msg("WhatsApp camera rotation")
	}
	s.orientation, s.perPacket = n, perPacket
}

func (s *videoSink) Close() error { return nil }

func (s *videoSink) WriteVideo(au []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.muted {
		return nil
	}
	now := time.Now()
	f := s.h264.Frame(au, now.Sub(s.last), s.orientation)
	s.last = now
	if len(f.Data) <= callmedia.MaxVideoBytes {
		f.Data = append([]byte(nil), f.Data...)
	}
	s.stream.Push(f)
	return nil
}

func (s *videoSink) state(v mc.VideoState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch v.Raw {
	case signaling.VideoStateEnabled:
		s.muted = false
		s.turn(uint8(v.Orientation)&3, false)
		s.stream.RequestKeyframe()
	case signaling.VideoStateDisabled, signaling.VideoStateStopped:
		s.muted = true
		s.stream.Push(callmedia.VideoFrame{Off: true})
	}
}

// All video signalling and outbound writes run off the receive loop. An
// upgrade grants receive permission only. No camera is announced until an
// actual Matrix camera delivers a decodable picture.
func (c *call) RunVideo(ctx context.Context, fromWA, toWA *callmedia.VideoStream, _ callmedia.VideoOptions) {
	if c.controls == nil {
		return
	}
	raw := c.raw
	log := c.login.log.With().Str("call_ref", callRef(c.ID())).Logger()
	sink := &videoSink{stream: fromWA, log: log}
	raw.ReceiveVideo(sink)
	defer raw.ReceiveVideo(nil)
	raw.OnVideoKeyframeRequest(toWA.RequestKeyframe)
	defer raw.OnVideoKeyframeRequest(nil)
	negotiated := raw.IsVideo()
	sending, pending, declined := false, false, false
	var orientation uint8
	raw.OnVideoState(func(v mc.VideoState) {
		sink.state(v)
		switch v.Raw {
		case signaling.VideoStateUpgradeRequest, signaling.VideoStateUpgradeRequestV2:
			if raw.AcceptVideo() == nil {
				negotiated = true
			}
		case signaling.VideoStateUpgradeAccept, signaling.VideoStateEnabled:
			negotiated = true
			if pending {
				sending = raw.IsSendingVideo()
				pending = false
				log.Info().Bool("sending", sending).Msg("WhatsApp accepted the Matrix camera")
			}
		case signaling.VideoStateUpgradeReject, signaling.VideoStateUpgradeCancel:
			if pending {
				pending = false
				declined = true
				log.Info().Msg("WhatsApp declined the Matrix camera")
			}
		}
	})
	defer raw.OnVideoState(nil)
	if negotiated {
		_ = raw.SetVideoEnabled(false)
		fromWA.RequestKeyframe()
	}
	toWA.RequestKeyframe()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-c.done:
			return
		case ev := <-c.controls:
			c.direct.HandleVideo(ev)
		case <-fromWA.Requests():
			c.direct.RequestVideoKeyframe()
		case f := <-toWA.Frames():
			if f.Off {
				if pending {
					_ = raw.StopVideo()
				} else if sending {
					_ = raw.SetVideoEnabled(false)
				}
				sending, pending, declined = false, false, false
				continue
			}
			if pending || declined {
				continue
			}
			if !sending {
				if !f.Key {
					toWA.RequestKeyframe()
					continue
				}
				if !negotiated {
					pending = raw.StartVideo() == nil
					declined = !pending
					log.Info().Bool("asked", pending).Msg("Asking WhatsApp to accept the Matrix camera")
					continue
				}
				if raw.SetVideoEnabled(true) != nil {
					declined = true
					continue
				}
				sending = true
				log.Info().Msg("Sending the Matrix camera to WhatsApp")
			}
			if orientation != f.Orientation {
				if c.direct.SetVideoOrientation(raw, int(f.Orientation)) == nil {
					orientation = f.Orientation
				}
			}
			if raw.SendVideoWithDuration(f.Data, f.Duration) != nil {
				toWA.RequestKeyframe()
			}
		}
	}
}
