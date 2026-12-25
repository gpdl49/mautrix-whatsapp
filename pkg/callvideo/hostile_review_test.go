package callvideo

import (
	"bytes"
	"math/rand/v2"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// A soundness check that passes: random FLV from a compromised FFmpeg and
// random Annex-B from either network reach no panic and no oversize output.
func TestReviewHostileParsers(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	var h H264
	for range 300000 {
		n := rng.IntN(64)
		if rng.IntN(100) == 0 {
			n = rng.IntN(1 << 12)
		}
		data := make([]byte, n)
		for k := range data {
			data[k] = byte(rng.Uint32())
			if rng.IntN(3) == 0 {
				data[k] = byte(rng.IntN(2)) // start codes, small lengths
			}
		}
		if n > 16 && rng.IntN(2) == 0 {
			data[0] = 9 // a video tag
			data[1], data[2], data[3] = 0, 0, byte(rng.IntN(n))
			data[11], data[12] = 0x17, 1
		}
		if au, err := readAVC(bytes.NewReader(data)); err == nil && len(au) > callmedia.MaxVideoBytes {
			t.Fatal("oversize access unit")
		}
		_ = readHeader(bytes.NewReader(data))
		_, _ = vp8Size(data)
		if f := h.Frame(data, time.Duration(rng.Int64()), uint8(rng.Uint32())); f.Orientation > 3 || len(f.Data) > 0 && (f.Duration < time.Millisecond || f.Duration > 200*time.Millisecond) {
			t.Fatalf("bad frame: %+v", f)
		}
		var e Encoder // no key picture and no process: must be refused without starting FFmpeg
		e.h264 = rng.IntN(2) == 0
		if n > 0 && !e.h264 {
			data[0] |= 1
		}
		if e.h264 {
			for i := range data { // no IDR
				if data[i]&31 == 5 {
					data[i]++
				}
			}
		}
		if _, err := e.Encode(t.Context(), data, callmedia.VideoOptions{}); err == nil {
			t.Fatal("accepted without an encoder")
		}
	}
}
