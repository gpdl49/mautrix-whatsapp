package rtccall

// Benchmarks for the per-packet receive paths. Run with:
//
//	go test -tags goolm -run '^$' -bench 'Jitter|CameraRTP' -benchmem ./pkg/rtccall/

import (
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// Everything in the receive side but the codec.
func BenchmarkJitterNoCodec(b *testing.B) {
	j := &jitterBuffer{}
	payload := make([]byte, 80)
	payload[0] = 0x78 // CELT fullband 20 ms, one frame
	now := time.Unix(1000, 0)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		j.push(uint16(i), uint32(i)*frameTicks, payload, now)
		// As advance does, without decoding.
		j.mu.Lock()
		if len(j.packets) > 3 {
			j.packets = append(j.packets[:0], j.packets[1:]...)
		}
		j.mu.Unlock()
	}
}

// A sender that advances one tick a packet and nobody reading: the 200 ms
// bound on timestamps alone holds every packet.
func BenchmarkJitterTinySteps(b *testing.B) {
	j := &jitterBuffer{}
	payload := make([]byte, 1200)
	payload[0] = 0x78
	now := time.Unix(1000, 0)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		j.push(uint16(i), uint32(i), payload, now)
	}
	b.ReportMetric(float64(len(j.packets)), "packets_held")
}

// cameraPackets splits a picture into RTP packets the way an SFU delivers it.
func cameraPackets(vp8 bool, size, mtu int) []*rtp.Packet {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*7 + 3) // no start codes
	}
	var payloader rtp.Payloader = &codecs.H264Payloader{}
	if vp8 {
		payloader = &codecs.VP8Payloader{}
		data[0] = 0x10
	} else {
		copy(data, []byte{0, 0, 0, 1, 0x41})
	}
	var out []*rtp.Packet
	payloads := payloader.Payload(uint16(mtu), data)
	for i, p := range payloads {
		out = append(out, &rtp.Packet{Header: rtp.Header{Marker: i == len(payloads)-1}, Payload: p})
	}
	return out
}

// One RTP packet of a 6 kB delta picture (about 1.4 Mbit/s at 30 fps).
func BenchmarkCameraRTP(b *testing.B) {
	for _, vp8 := range []bool{false, true} {
		name := "h264"
		if vp8 {
			name = "vp8"
		}
		b.Run(name, func(b *testing.B) {
			packets := cameraPackets(vp8, 6000, 1200)
			stream := callmedia.NewVideoStream()
			a := cameraRTP{stream: stream, vp8: vp8}
			var seq uint16
			var ts uint32
			b.ReportAllocs()
			b.ReportMetric(float64(len(packets)), "packets/picture")
			for i := 0; b.Loop(); i++ {
				p := packets[i%len(packets)]
				p.SequenceNumber = seq
				p.Timestamp = ts
				seq++
				if p.Marker {
					ts += 3000
				}
				a.push(p)
				select {
				case <-stream.Frames():
				default:
				}
				select {
				case <-stream.Requests():
				default:
				}
			}
		})
	}
}
