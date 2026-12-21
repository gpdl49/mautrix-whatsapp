package rtccall

import (
	"math"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// toneShare returns the share of the signal's energy at one frequency, and its
// level.
func toneShare(pcm []float32, hz float64) (share, rms float64) {
	// Measured in blocks, so that a phase jump in between does not matter.
	const block = callmedia.SampleRate / 10
	var total, tone float64
	blocks := 0
	for len(pcm) >= block {
		var sum, re, im float64
		for i, v := range pcm[:block] {
			a := 2 * math.Pi * hz * float64(i) / callmedia.SampleRate
			sum += float64(v) * float64(v)
			re += float64(v) * math.Cos(a)
			im += float64(v) * math.Sin(a)
		}
		total += sum
		tone += 2 * (re*re + im*im) / block
		pcm = pcm[block:]
		blocks++
	}
	if total == 0 {
		return 0, 0
	}
	return tone / total, math.Sqrt(total / float64(block*blocks))
}
