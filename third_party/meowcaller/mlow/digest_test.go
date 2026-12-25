package mlow

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"math/rand"
	"runtime"
	"testing"
)

// Output digests for a fixed input, pinned per architecture: Go fuses
// multiply-adds on arm64 but not on amd64, so the float paths can differ in
// the last bit. An optimisation must keep them unchanged. The arm64 values
// were taken before encoder scratch reuse. Other architectures are covered by
// TestScratchReuseIsBitExact.
var codecDigests = map[string]struct{ encode, decode string }{
	"arm64": {"91e32cfee2f675911203ee834c2414386e9585788bb43b1492317a0e887d58fa",
		"87643a9217c7c8e2f47fba16ecb896fe645fd1c425e66ba7a476dcad68d5583a"},
}

const digestFrame = 960 // 60 ms at 16 kHz

// digestInput is speech-like (a 120 Hz harmonic stack with a slow envelope),
// then white noise, one silent frame, and speech again, so the encoder takes
// its voiced, unvoiced and silence paths.
func digestInput() [][]float32 {
	var out [][]float32
	speech := func(frames int, seed int64) {
		rng := rand.New(rand.NewSource(seed))
		n := 0
		for range frames {
			pcm := make([]float32, digestFrame)
			for i := range pcm {
				t := float64(n) / 16000
				env := 0.5 + 0.5*math.Sin(2*math.Pi*3*t)
				v := 0.0
				for h := 1; h <= 8; h++ {
					v += math.Sin(2*math.Pi*120*float64(h)*t) / float64(h)
				}
				pcm[i] = float32(0.25*env*v + 0.01*(rng.Float64()*2-1))
				n++
			}
			out = append(out, pcm)
		}
	}
	speech(150, 1)
	rng := rand.New(rand.NewSource(2))
	for range 100 {
		pcm := make([]float32, digestFrame)
		for i := range pcm {
			pcm[i] = float32(0.2 * (rng.Float64()*2 - 1))
		}
		out = append(out, pcm)
	}
	out = append(out, make([]float32, digestFrame))
	speech(50, 3)
	return out
}

func codecDigest(t *testing.T) (encode, decode string) {
	t.Helper()
	enc := NewMlowEncoder()
	dec := NewMlowDecoder()
	eh, dh := sha256.New(), sha256.New()
	var b [4]byte
	for _, f := range digestInput() {
		payload, err := enc.Encode(f)
		if err != nil {
			t.Fatal(err)
		}
		eh.Write(payload)
		eh.Write([]byte{0xff})
		for _, v := range dec.Decode(payload) {
			binary.LittleEndian.PutUint32(b[:], math.Float32bits(v))
			dh.Write(b[:])
		}
		dh.Write([]byte{0xff})
	}
	return hex.EncodeToString(eh.Sum(nil)), hex.EncodeToString(dh.Sum(nil))
}

func TestCodecOutputDigest(t *testing.T) {
	gotEnc, gotDec := codecDigest(t)
	want, ok := codecDigests[runtime.GOARCH]
	if !ok {
		t.Skipf("no pinned codec digest for GOARCH=%s (encoder %s, decoder %s)", runtime.GOARCH, gotEnc, gotDec)
	}
	if gotEnc != want.encode {
		t.Errorf("%s encoder digest %s, want %s", runtime.GOARCH, gotEnc, want.encode)
	}
	if gotDec != want.decode {
		t.Errorf("%s decoder digest %s, want %s", runtime.GOARCH, gotDec, want.decode)
	}
}

// Reused scratch must give the same output as scratch allocated on every use,
// on whatever architecture runs the test (CI runs amd64).
func TestScratchReuseIsBitExact(t *testing.T) {
	reusedEnc, reusedDec := codecDigest(t)
	freshScratch = true
	defer func() { freshScratch = false }()
	freshEnc, freshDec := codecDigest(t)
	if reusedEnc != freshEnc || reusedDec != freshDec {
		t.Fatalf("%s: reused scratch encoder %s decoder %s, fresh scratch encoder %s decoder %s",
			runtime.GOARCH, reusedEnc, reusedDec, freshEnc, freshDec)
	}
	t.Logf("%s encoder digest %s, decoder digest %s", runtime.GOARCH, reusedEnc, reusedDec)
}
