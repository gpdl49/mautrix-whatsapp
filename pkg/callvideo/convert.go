package callvideo

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const (
	maxFailures    = 6
	healthyFrames  = 60
	slowPicture    = 100 * time.Millisecond
	slowBeforeWarn = 30
	// maxInside covers FFmpeg starting and any pictures its decoder holds back.
	maxInside = 8
)

var errStalled = errors.New("video encoder stalled")

func logFailure(log zerolog.Logger, err error) {
	switch {
	case errors.Is(err, errProtection):
		log.Warn().Msg("Could not disable bridge core dumps, refusing video conversion")
	case errors.Is(err, ErrLimit):
		log.Warn().Msg("Video encoder limit reached")
	default:
		log.Warn().Msg("Video conversion failed")
	}
	log.Debug().Err(err).Msg("Video conversion error")
}

func backoff(failures int) time.Duration {
	return min(250*time.Millisecond<<min(failures, 7), 30*time.Second)
}

func wait(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// ConvertVP8 consumes a bounded queue of complete VP8 pictures. When the
// encoder can't keep up, for example while it starts, the producer drops
// pictures up to the next VP8 keyframe. The encoder itself never loses a
// reference picture, so its output stays decodable and it needn't restart.
// Every VP8 keyframe becomes an H.264 keyframe.
//
// It returns only when conversion can't work: the encoder limit is reached,
// the process can't be protected, or it fails repeatedly.
func ConvertVP8(ctx context.Context, src, dst *callmedia.VideoStream, opts callmedia.VideoOptions, log zerolog.Logger) {
	var enc Encoder
	defer enc.Close()
	var h H264
	var failures, healthy, slow int
	defer dst.Push(callmedia.VideoFrame{Off: true})
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-dst.Requests():
			src.RequestKeyframe()
		case f := <-src.Frames():
			if f.Off {
				enc.Close()
				dst.Push(f)
				continue
			}
			start := time.Now()
			au, err := enc.Encode(ctx, f.Data, opts)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				enc.stop()
				healthy = 0
				failures++
				if failures == 1 {
					logFailure(log, err)
				}
				if errors.Is(err, ErrLimit) || errors.Is(err, errProtection) || failures >= maxFailures {
					log.Warn().Int("failures", failures).Msg("Stopped converting the Matrix camera, continuing with audio and incoming video")
					return
				}
				wait(ctx, backoff(failures))
				src.Discard()
				continue
			}
			if healthy++; healthy >= healthyFrames {
				failures = 0
			}
			// The first picture includes the time FFmpeg takes to start.
			if took := time.Since(start); enc.index == 1 {
				log.Debug().Dur("took", took).Msg("Video encoder started")
			} else if took > slowPicture {
				if slow++; slow == slowBeforeWarn {
					log.Warn().Dur("took", took).Msg("Video encoder is slow, the camera will drop pictures")
				}
			}
			dst.Push(h.Frame(au, f.Duration, f.Orientation))
		}
	}
}

// Upright turns WhatsApp pictures the right way up. Phones send the picture
// as the sensor sees it plus a rotation, which neither the LiveKit SDK nor its
// server can pass on: they don't negotiate the video-orientation RTP extension,
// and browsers ignore rotation inside H.264. So rotated pictures are decoded,
// turned and encoded again. Upright ones pass through untouched.
//
// The encoder can only change at a keyframe. If it's unavailable, a sideways
// picture is still better than none.
func Upright(ctx context.Context, src, dst *callmedia.VideoStream, opts callmedia.VideoOptions, log zerolog.Logger) {
	enc := Encoder{h264: true}
	defer enc.Close()
	var h H264
	var turn uint8
	var retry time.Time
	var failures, healthy, inside int
	var duration time.Duration
	needKey := true
	// The watchdog in Encode only covers handing a picture over.
	stalled := time.NewTimer(startTimeout)
	defer stalled.Stop()
	fail := func(err error) {
		enc.Close()
		inside, healthy = 0, 0
		needKey = true
		failures++
		if failures == 1 {
			logFailure(log, err)
			log.Warn().Msg("Could not rotate the WhatsApp camera, showing it sideways for now")
		}
		retry = time.Now().Add(backoff(failures + 2))
		src.RequestKeyframe()
	}
	for ctx.Err() == nil {
		// Apply backpressure while the encoder is behind. The producer then
		// drops pictures up to the next keyframe.
		frames := src.Frames()
		if inside >= maxInside {
			frames = nil
		}
		select {
		case <-ctx.Done():
			return
		case <-dst.Requests():
			src.RequestKeyframe()
		case <-stalled.C:
			if inside >= maxInside {
				fail(errStalled)
			}
		case au, ok := <-enc.pictures:
			if !ok {
				fail(io.ErrUnexpectedEOF)
				continue
			}
			inside = max(0, inside-1)
			stalled.Reset(frameTimeout)
			if healthy++; healthy >= healthyFrames {
				failures = 0
			}
			dst.Push(h.Frame(au, duration, 0))
		case f := <-frames:
			if f.Off {
				enc.Close()
				inside = 0
				needKey = true
				dst.Push(f)
				continue
			}
			want := f.Orientation & 3
			if time.Now().Before(retry) {
				want = 0
			}
			if f.Key {
				if want != turn {
					log.Debug().Uint8("quarter_turns", want).Msg("Rotating the WhatsApp camera")
				}
				turn = want
				needKey = false
			} else if needKey || want != turn {
				src.RequestKeyframe()
				if needKey {
					continue
				}
			}
			f.Orientation = 0
			if turn != 0 {
				enc.turn = turn
				duration = f.Duration
				_, err := enc.Encode(ctx, f.Data, opts)
				if ctx.Err() != nil {
					return
				}
				if err == nil {
					if enc.index == 1 {
						inside = 0
					}
					inside++
					limit := frameTimeout
					if enc.index <= maxInside {
						limit = startTimeout
					}
					if inside == maxInside {
						stalled.Reset(limit)
					}
					continue
				}
				fail(err)
				if !f.Key {
					continue
				}
				// Show this picture sideways instead.
				turn, needKey = 0, false
			}
			enc.Close()
			inside = 0
			dst.Push(f)
		}
	}
}
