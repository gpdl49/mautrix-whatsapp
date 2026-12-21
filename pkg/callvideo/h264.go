// Package callvideo handles encoded camera frames only. Pixel decoding
// happens exclusively in the external VP8 converter.
package callvideo

import (
	"bytes"
	"time"

	"github.com/purpshell/meowcaller/rtp"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// Adapted from h264ParameterSetRepeater in mautrix/whatsapp rajeh/calls
// (3f84600). Keep the latest SPS/PPS per source so a late subscriber can
// decode an IDR even when the sender signalled parameters separately.
type H264 struct{ sps, pps []byte }

func (h *H264) Frame(data []byte, duration time.Duration, orientation uint8) callmedia.VideoFrame {
	if len(data) > callmedia.MaxVideoBytes || bytes.Count(data, []byte{0, 0, 1}) > 256 {
		return callmedia.VideoFrame{}
	}
	var idr, hasSPS, hasPPS, hasPicture bool
	units := rtp.SplitAnnexB(data)
	for _, n := range units {
		switch n[0] & 31 {
		case 1:
			hasPicture = true
		case 5:
			idr = true
			hasPicture = true
		case 7, 8:
			if len(n) > 4096 {
				return callmedia.VideoFrame{}
			}
			if n[0]&31 == 7 {
				hasSPS = true
				h.sps = bytes.Clone(n)
			} else {
				hasPPS = true
				h.pps = bytes.Clone(n)
			}
		}
	}
	if !hasPicture {
		return callmedia.VideoFrame{}
	}
	if idr && (!hasSPS || !hasPPS) {
		if len(h.sps) == 0 || len(h.pps) == 0 {
			return callmedia.VideoFrame{}
		}
		data = appendNAL(appendNAL(nil, h.sps), h.pps)
		for _, n := range units {
			if n[0]&31 != 7 && n[0]&31 != 8 {
				data = appendNAL(data, n)
			}
		}
	}
	if duration < time.Millisecond || duration > 200*time.Millisecond {
		duration = time.Second / 30
	}
	return callmedia.VideoFrame{Data: data, Key: idr, Duration: duration, Orientation: orientation & 3}
}
func appendNAL(dst, n []byte) []byte { return append(append(dst, 0, 0, 0, 1), n...) }
