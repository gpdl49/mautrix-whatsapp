package rtccall

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/livekit/protocol/livekit"
	lk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/callvideo"
)

// Adapted from mautrix/whatsapp rajeh/calls (3f84600) voip/livekit.go.
// Make each direction independent. A failed encoder or unsupported remote
// codec should not prevent the user from seeing the WhatsApp camera.
type cameras struct {
	room    *lk.Room
	allowed func(string) bool
	log     zerolog.Logger
	opts    callmedia.VideoOptions

	// publishTrack replaces room.LocalParticipant.PublishTrack in tests.
	publishTrack func(*lk.LocalTrack, *lk.TrackPublicationOptions) (*lk.LocalTrackPublication, error)
	// retry is the first delay before publishing again after a failure.
	retry time.Duration
}

const (
	publishRetry    = time.Second
	maxPublishRetry = 30 * time.Second
)

func (v cameras) publishBackoff(failures int) time.Duration {
	base := v.retry
	if base <= 0 {
		base = publishRetry
	}
	return min(base<<min(failures-1, 6), maxPublishRetry)
}

func (v cameras) worker(fn func()) {
	defer func() {
		if recover() != nil {
			v.log.Warn().Msg("Camera worker failed, continuing with audio")
		}
	}()
	fn()
}

// Publish only on the first decodable picture. The SDK publishes synchronously,
// potentially waiting for a signalling timeout. Do not hold up audio teardown.
//
// If publishing fails, pause stops the conversion feeding fromWA for a growing
// delay, which releases its encoder. Publishing is tried again on the first
// keyframe after it.
func (v cameras) publish(ctx context.Context, fromWA *callmedia.VideoStream, pause func(time.Duration)) {
	var track *lk.LocalTrack
	var pub *lk.LocalTrackPublication
	defer func() {
		if track != nil {
			_ = track.Close()
		}
	}()
	publishTrack := v.publishTrack
	if publishTrack == nil {
		publishTrack = func(t *lk.LocalTrack, o *lk.TrackPublicationOptions) (*lk.LocalTrackPublication, error) {
			return v.room.LocalParticipant.PublishTrack(t, o)
		}
	}
	var needKey = true
	var failures int
	var retry time.Time
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case f := <-fromWA.Frames():
			if f.Off {
				if pub != nil {
					pub.SetMuted(true)
				}
				needKey = true
				continue
			}
			if needKey && !f.Key {
				fromWA.RequestKeyframe()
				continue
			}
			if track == nil && time.Now().Before(retry) {
				// A picture from before the pause took effect.
				continue
			}
			if track == nil {
				var err error
				track, err = lk.NewLocalTrack(webrtc.RTPCodecCapability{
					MimeType: webrtc.MimeTypeH264, ClockRate: 90000,
					SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
				}, lk.WithRTCPHandler(func(pkt rtcp.Packet) {
					switch pkt.(type) {
					case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
						fromWA.RequestKeyframe()
					}
				}))
				if err == nil {
					track.OnBind(fromWA.RequestKeyframe)
					pub, err = publishTrack(track, &lk.TrackPublicationOptions{
						Name: "whatsapp-camera", Source: livekit.TrackSource_CAMERA, VideoWidth: 1280, VideoHeight: 720,
					})
				}
				if ctx.Err() != nil {
					return
				}
				if err != nil {
					if track != nil {
						_ = track.Close()
					}
					track, pub = nil, nil
					failures++
					delay := v.publishBackoff(failures)
					if failures == 1 {
						v.log.Warn().Msg("Could not publish WhatsApp camera, continuing with audio and retrying")
					}
					v.log.Debug().Err(scrub(err)).Int("failures", failures).Dur("retry_in", delay).Msg("Camera publish failed")
					retry = time.Now().Add(delay)
					needKey = true
					pause(delay)
					continue
				}
				if failures > 0 {
					v.log.Info().Int("failures", failures).Msg("Published WhatsApp camera after retrying")
					failures = 0
				}
			}
			if !track.IsBound() {
				needKey = true
				fromWA.RequestKeyframe()
				continue
			}
			if pub.IsMuted() {
				pub.SetMuted(false)
			}
			if err := track.WriteSample(media.Sample{Data: f.Data, Duration: f.Duration}, nil); err != nil {
				needKey = true
				fromWA.RequestKeyframe()
				continue
			}
			needKey = false
		}
	}
}

// Choose a single camera of a participant authenticated by the same Matrix
// membership check as audio. Never subscribe to screen shares.
func (v cameras) camera() (*lk.RemoteParticipant, *lk.RemoteTrackPublication) {
	for _, p := range v.room.GetRemoteParticipants() {
		if !v.allowed(p.Identity()) {
			continue
		}
		for _, publication := range p.TrackPublications() {
			pub, ok := publication.(*lk.RemoteTrackPublication)
			if ok && pub.Kind() == lk.TrackKindVideo && pub.Source() == livekit.TrackSource_CAMERA && !pub.IsMuted() {
				return p, pub
			}
		}
	}
	return nil, nil
}

func (v cameras) receive(ctx context.Context, toWA *callmedia.VideoStream) {
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	var requested, disabled *lk.RemoteTrackPublication
	var last time.Time
	for ctx.Err() == nil {
		p, pub := v.camera()
		if disabled != nil && (disabled.IsMuted() || disabled != pub) {
			disabled = nil
			requested = nil
		}
		if pub != nil && pub != disabled {
			if track := pub.TrackRemote(); track != nil {
				if v.read(ctx, p, pub, track, toWA) {
					// Retry only when the camera is toggled or replaced.
					disabled = pub
					_ = pub.SetSubscribed(false)
				}
				toWA.Push(callmedia.VideoFrame{Off: true})
			} else if pub != requested || time.Since(last) > 2*time.Second {
				_ = pub.SetSubscribed(true)
				requested, last = pub, time.Now()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// read returns true if this publication must stay disabled until a camera toggle.
func (v cameras) read(parent context.Context, p *lk.RemoteParticipant, pub *lk.RemoteTrackPublication, track *webrtc.TrackRemote, toWA *callmedia.VideoStream) bool {
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	a := cameraRTP{stream: toWA}
	if receiver := pub.Receiver(); receiver != nil {
		for _, ext := range receiver.GetParameters().HeaderExtensions {
			if ext.URI == "urn:3gpp:video-orientation" {
				a.cvo = uint8(ext.ID)
			}
		}
	}
	switch strings.ToLower(track.Codec().MimeType) {
	case strings.ToLower(webrtc.MimeTypeH264):
	case strings.ToLower(webrtc.MimeTypeVP8):
		a.vp8 = true
		a.stream = callmedia.NewVideoStream()
		wg.Go(func() {
			defer cancel()
			v.worker(func() {
				callvideo.ConvertVP8(ctx, a.stream, toWA, v.opts, v.log)
			})
		})
	default:
		v.log.Warn().Msg("Unsupported camera codec, continuing with audio and incoming video")
		return true
	}
	a.stream.RequestKeyframe()
	for ctx.Err() == nil && !pub.IsMuted() && pub.TrackRemote() == track && v.allowed(p.Identity()) {
		select {
		case <-a.stream.Requests():
			p.WritePLI(track.SSRC())
		default:
		}
		if err := track.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
			break
		}
		packet, _, err := track.ReadRTP()
		if errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		if err != nil {
			break
		}
		if ctx.Err() == nil && !pub.IsMuted() && v.allowed(p.Identity()) {
			a.push(packet)
		}
	}
	return parent.Err() == nil && ctx.Err() != nil && a.vp8
}
