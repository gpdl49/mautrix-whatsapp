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
func (v cameras) publish(ctx context.Context, fromWA *callmedia.VideoStream) {
	var track *lk.LocalTrack
	var pub *lk.LocalTrackPublication
	defer func() {
		if track != nil {
			_ = track.Close()
		}
	}()
	var needKey = true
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
					pub, err = v.room.LocalParticipant.PublishTrack(track, &lk.TrackPublicationOptions{
						Name: "whatsapp-camera", Source: livekit.TrackSource_CAMERA, VideoWidth: 1280, VideoHeight: 720,
					})
				}
				if err != nil {
					v.log.Warn().Msg("Could not publish WhatsApp camera, continuing with audio")
					return
				}
				if ctx.Err() != nil {
					return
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
			data := f.Data
			if f.Orientation != 0 {
				data = callvideo.WithOrientation(data, f.Orientation)
			}
			if err := track.WriteSample(media.Sample{Data: data, Duration: f.Duration}, nil); err != nil {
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
