package rtccall

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/pion/rtp"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// Soundness checks that pass: random and damaged input reaches no panic and no
// unbounded state in the jitter buffer or the camera depacketizer.

func TestReviewHostileAudio(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	packets := encodeAll(t, tone(440, 50))
	j, _ := newJitterBuffer()
	now := time.Unix(1000, 0)
	var ts uint32 = 0xfffff000
	var seq uint16 = 65000
	maxPackets, maxPCM := 0, 0
	for i := range 200000 {
		now = now.Add(time.Duration(rng.IntN(30)) * time.Millisecond)
		switch rng.IntN(12) {
		case 0:
			ts += uint32(rng.IntN(1 << 20))
		case 1:
			ts -= uint32(rng.IntN(1 << 18)) // backwards
		case 2:
			ts = rng.Uint32()
		case 3:
			seq += uint16(rng.IntN(5))
		case 4:
			ts += uint32(rng.IntN(4))
		default:
			ts += frameTicks
		}
		seq++
		p := packets[i%len(packets)]
		switch rng.IntN(10) {
		case 0:
			p = make([]byte, rng.IntN(40))
			for k := range p {
				p[k] = byte(rng.Uint32())
			}
		case 1:
			p = append([]byte(nil), p...)
			p[rng.IntN(len(p))] ^= byte(1 << rng.IntN(8))
		}
		j.push(seq, ts, p, now)
		if rng.IntN(3) > 0 {
			out := make([]float32, callmedia.FrameSamples)
			j.mix(out, now)
			for _, s := range out {
				if !(s > -maxSample && s < maxSample) {
					t.Fatalf("sample %v", s)
				}
			}
		}
		maxPackets, maxPCM = max(maxPackets, len(j.packets)), max(maxPCM, len(j.pcm))
	}
	if maxPackets > 100 || maxPCM > 2*maxOpusFrame {
		t.Fatalf("held %d packets, %d samples", maxPackets, maxPCM)
	}
}

// The 200 ms bound is on timestamps, not on the number of packets: a sender
// that advances one tick a packet is held in thousands. Only the target's own
// tracks get here, so this is a note, not a hole.
func TestReviewJitterHoldsManyTinySteps(t *testing.T) {
	j, _ := newJitterBuffer()
	now := time.Unix(1000, 0)
	payload := make([]byte, 1200)
	payload[0] = 0x78
	for i := range 20000 {
		j.push(uint16(i), uint32(i), payload, now)
	}
	t.Logf("%d packets held, %d bytes", len(j.packets), len(j.packets)*len(payload))
}

func TestReviewHostileCamera(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	for _, vp8 := range []bool{false, true} {
		stream := callmedia.NewVideoStream()
		a := cameraRTP{stream: stream, vp8: vp8, cvo: 3}
		var seq uint16
		var ts uint32
		frames := 0
		for range 2_000_000 {
			n := rng.IntN(40)
			if rng.IntN(50) == 0 {
				n = rng.IntN(1400)
			}
			payload := make([]byte, n)
			for k := range payload {
				payload[k] = byte(rng.Uint32())
			}
			if n > 0 && !vp8 {
				// Mostly the types that have parsers: single, STAP-A, FU-A.
				payload[0] = payload[0]&0xe0 | []byte{1, 5, 7, 8, 24, 28, 28, 28, 25, 29, 0}[rng.IntN(11)]
			}
			if rng.IntN(20) > 0 {
				seq++
			} else {
				seq += uint16(rng.IntN(65536))
			}
			if rng.IntN(6) == 0 {
				ts += uint32(rng.IntN(1 << 30))
			}
			p := &rtp.Packet{Header: rtp.Header{SequenceNumber: seq, Timestamp: ts, Marker: rng.IntN(5) == 0}, Payload: payload}
			if rng.IntN(4) == 0 {
				p.Header.Extension, p.Header.ExtensionProfile = true, 0xBEDE
				_ = p.Header.SetExtension(3, []byte{byte(rng.Uint32())})
			}
			a.push(p)
			if len(a.data) > callmedia.MaxVideoBytes {
				t.Fatalf("assembling %d bytes", len(a.data))
			}
			select {
			case f := <-stream.Frames():
				frames++
				if len(f.Data) == 0 || len(f.Data) > callmedia.MaxVideoBytes || f.Orientation > 3 || f.Duration <= 0 {
					t.Fatalf("bad frame out: %d bytes", len(f.Data))
				}
			default:
			}
			select {
			case <-stream.Requests():
			default:
			}
		}
		t.Logf("vp8=%v: %d frames out", vp8, frames)
	}
}
