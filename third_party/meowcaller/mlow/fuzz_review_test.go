package mlow

import (
	"math"
	"testing"
	"time"
)

func reviewTone(n int, hz float64, amp float32) []float32 {
	out := make([]float32, n)
	for i := range out {
		out[i] = amp * float32(math.Sin(2*math.Pi*hz*float64(i)/16000))
	}
	return out
}

// FuzzReviewMlowDecode feeds arbitrary (post-SRTP-auth) payloads to the stateful
// decoder. A panic here is reachable by any authenticated call peer.
func FuzzReviewMlowDecode(f *testing.F) {
	enc := NewMlowEncoder()
	for i := 0; i < 6; i++ {
		p, err := enc.Encode(reviewTone(960, 200+float64(i)*170, 0.4))
		if err == nil {
			f.Add(p, uint8(0))
			f.Add(p, uint8(1))
		}
	}
	p, _ := enc.Encode(make([]float32, 960))
	f.Add(p, uint8(0))
	f.Add([]byte{0x92, 2, 1, 0x50, 0x50, 1, 2, 3}, uint8(0))
	f.Fuzz(func(t *testing.T, data []byte, red uint8) {
		if len(data) > 1400 {
			return
		}
		d := NewMlowDecoder()
		d.SetRedundancy(int(red % 3))
		start := time.Now()
		for i := 0; i < 3; i++ {
			out := d.Decode(data)
			if len(out) > 8*3840 {
				t.Fatalf("decoded %d samples from %d bytes", len(out), len(data))
			}
			for _, v := range out {
				if v != v || v > 1.0001 || v < -1.0001 {
					t.Fatalf("sample out of range: %v", v)
				}
			}
		}
		if el := time.Since(start); el > 2*time.Second {
			t.Fatalf("decode took %v", el)
		}
	})
}

func FuzzReviewDepackSplitRed(f *testing.F) {
	f.Add([]byte{0x81, 2, 0x01, 1, 2, 3, 4})
	f.Fuzz(func(t *testing.T, data []byte) {
		frames, err := DepackSplitRed(data)
		if err != nil {
			return
		}
		total := 0
		for _, fr := range frames {
			total += len(fr.Data)
		}
		if total > len(data) {
			t.Fatalf("frames exceed input")
		}
	})
}
