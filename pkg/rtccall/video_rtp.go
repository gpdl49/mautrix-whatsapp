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
	// size is the last picture's size, to allocate the next one at once.
	size int
}

// assemblyHint is the least a picture is allocated: a few RTP packets.
const assemblyHint = 4096

var annexBStart = []byte{0, 0, 0, 1}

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
	var payload, prefix []byte
	var err error
	if a.vp8 {
		var vp codecs.VP8Packet
		payload, err = vp.Unmarshal(p.Payload)
		if (vp.S == 1 && vp.PID == 0) != (len(a.data) == 0) {
			a.loss()
			return
		}
	} else {
		// Single NAL units and FU-A fragments go straight into the picture,
		// as Pion's depacketizer would assemble them, without its copies.
		switch typ := p.Payload[0] & 31; {
		case typ == 28:
			if len(p.Payload) < 3 || (p.Payload[1]&128 != 0) == a.fragment {
				a.loss()
				return
			}
			if !a.fragment {
				prefix = []byte{0, 0, 0, 1, p.Payload[0]&0x60 | p.Payload[1]&31}
			}
			a.fragment = p.Payload[1]&64 == 0
			payload = p.Payload[2:]
		case a.fragment:
			a.loss()
			return
		case typ > 0 && typ < 24:
			prefix, payload = annexBStart, p.Payload
		default:
			payload, err = a.depacketizer.Unmarshal(p.Payload)
		}
	}
	if err != nil || len(prefix)+len(payload)+len(a.data) > callmedia.MaxVideoBytes {
		a.loss()
		return
	}
	if a.data == nil {
		// The picture is handed on whole, so its buffer can't be reused.
		a.data = make([]byte, 0, min(max(a.size+a.size/4, len(prefix)+len(payload), assemblyHint), callmedia.MaxVideoBytes))
	}
	a.data = append(append(a.data, prefix...), payload...)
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
	a.size = len(a.data)
	a.data = nil
}
