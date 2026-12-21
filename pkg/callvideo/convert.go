package callvideo

import (
	"context"
	"errors"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// ConvertVP8 consumes a bounded queue of complete VP8 pictures. Any backlog
// beyond three pictures is dropped by the producer. Flush the decoder when
// recovering from a drop, so the next output is also a keyframe.
func ConvertVP8(ctx context.Context, src, dst *callmedia.VideoStream, opts callmedia.VideoOptions, log zerolog.Logger) {
	var enc Encoder
	defer enc.Close()
	var h H264
	var slow int
	var refresh bool
	defer dst.Push(callmedia.VideoFrame{Off: true})
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-dst.Requests():
			refresh = true
			src.RequestKeyframe()
		case f := <-src.Frames():
			if f.Off {
				enc.Close()
				dst.Push(f)
				continue
			}
			if f.Key && refresh {
				enc.stop()
				refresh = false
			}
			start := time.Now()
			au, err := enc.Encode(ctx, f.Data, opts)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				switch {
				case errors.Is(err, errProtection):
					log.Warn().Msg("Could not disable bridge core dumps, refusing video conversion and continuing with audio and passthrough")
					log.Debug().Err(err).Msg("Video process protection failed")
				case errors.Is(err, ErrLimit):
					log.Warn().Msg("Video encoder limit reached, continuing with audio and incoming video")
				default:
					log.Warn().Msg("Video conversion failed, continuing with audio and incoming video")
					log.Debug().Err(err).Msg("VP8 encoder stopped")
				}
				return
			}
			if time.Since(start) > 100*time.Millisecond || len(src.Frames()) >= 2 {
				slow++
				if slow >= 3 {
					log.Warn().Msg("Video encoder fell behind, continuing with audio and incoming video")
					return
				}
				src.Discard()
				refresh = true
				continue
			}
			if !f.Key {
				slow = 0
			}
			dst.Push(h.Frame(au, f.Duration, f.Orientation))
		}
	}
}
