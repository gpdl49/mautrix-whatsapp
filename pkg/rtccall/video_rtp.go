package rtccall

import (
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/callvideo"
)

// As in rajeh/calls livekit.go, use Pion depacketizers and repeat
// parameter sets at random access points. Limit fragments as well as
// assembled bytes. A malicious FU-A sequence may never have an end bit.
// A gap sacrifices pictures until a keyframe instead of buffering late RTP.
type cameraRTP struct {
	stream           *callmedia.VideoStream
	vp8              bool
	cvo, orientation uint8
	h264             callvideo.H264
	seen             bool
	next             uint16
	timestamp, last  uint32
	bad, fragment    bool
	bytes            int
	depacketizer     codecs.H264Packet
	data             []byte
}

func (a *cameraRTP) loss() {
	a.bad = true
	a.data = nil
	a.depacketizer = codecs.H264Packet{}
	a.stream.Discard()
}

func (a *cameraRTP) push(p *rtp.Packet) {
	if a.seen && p.SequenceNumber != a.next {
		if int16(p.SequenceNumber-a.next) < 0 {
			return
		}
		a.loss()
	}
	a.next = p.SequenceNumber + 1
	if a.timestamp != p.Timestamp || !a.seen {
		if a.bytes != 0 {
			a.loss()
		}
		a.timestamp = p.Timestamp
		a.bytes = 0
		a.bad = false
		a.fragment = false
	}
	a.seen = true
	if len(p.Payload) == 0 || a.bad {
		return
	}
	if a.cvo != 0 {
		if ext := p.GetExtension(a.cvo); len(ext) > 0 {
			a.orientation = ext[0] & 3
		}
	}
	a.bytes += len(p.Payload)
	if a.bytes > callmedia.MaxVideoBytes {
		a.loss()
		return
	}
	var payload []byte
	var err error
	if a.vp8 {
		var vp codecs.VP8Packet
		payload, err = vp.Unmarshal(p.Payload)
		if (vp.S == 1 && vp.PID == 0) != (len(a.data) == 0) {
			a.loss()
			return
		}
	} else {
		if p.Payload[0]&31 == 28 {
			if len(p.Payload) < 3 || (p.Payload[1]&128 != 0) == a.fragment {
				a.loss()
				return
			}
			a.fragment = p.Payload[1]&64 == 0
		} else if a.fragment {
			a.loss()
			return
		}
		payload, err = a.depacketizer.Unmarshal(p.Payload)
	}
	if err != nil || len(payload)+len(a.data) > callmedia.MaxVideoBytes {
		a.loss()
		return
	}
	a.data = append(a.data, payload...)
	if !p.Marker {
		return
	}
	if a.fragment || len(a.data) == 0 {
		a.loss()
		return
	}
	d := time.Duration(p.Timestamp-a.last) * time.Second / 90000
	if a.last == 0 || d < time.Millisecond || d > 200*time.Millisecond {
		d = time.Second / 30
	}
	a.last = p.Timestamp
	if a.vp8 {
		a.stream.Push(callmedia.VideoFrame{Data: a.data, Duration: d, Orientation: a.orientation, Key: a.data[0]&1 == 0})
	} else {
		a.stream.Push(a.h264.Frame(a.data, d, a.orientation))
	}
	a.bytes = 0
	a.data = nil
}
