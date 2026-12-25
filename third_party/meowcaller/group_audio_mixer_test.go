package meowcaller

import "testing"

// homestacks: the in-place buffers keep the mixer's behaviour.
func TestParticipantAudioMixerReuse(t *testing.T) {
	m := newParticipantAudioMixer()
	frame := func(v float32, n int) []float32 {
		f := make([]float32, n)
		for i := range f {
			f[i] = v + float32(i)
		}
		return f
	}
	// Overflow keeps the newest samples.
	for i := 0; i < 6; i++ {
		m.Add("a", frame(float32(i*FrameSamples), FrameSamples))
	}
	b := make([]float32, participantAudioMixerPrefillSamples)
	for i := range b {
		b[i] = 0.25
	}
	m.Add("b", b)
	q := m.streams["a"]
	if q.n != participantAudioMixerMaxSamples || q.buf[0] != float32(2*FrameSamples) {
		t.Fatalf("queue a: n=%d first=%v", q.n, q.buf[0])
	}
	chunk, ok := m.MixChunk()
	if !ok || len(chunk) != participantAudioMixChunkSamples || chunk[0] != 1 || chunk[1] != 1 {
		t.Fatalf("first chunk ok=%v %v", ok, chunk[:2]) // clamped to 1
	}
	if q.n != participantAudioMixerMaxSamples-participantAudioMixChunkSamples || q.buf[0] != float32(2*FrameSamples+participantAudioMixChunkSamples) {
		t.Fatalf("after mix: n=%d first=%v", q.n, q.buf[0])
	}
	m.Retain([]string{"b"})
	if _, ok := m.streams["a"]; ok {
		t.Fatal("a kept after Retain")
	}
	chunk, ok = m.MixChunk()
	if !ok || chunk[0] != 0.25 || chunk[participantAudioMixChunkSamples-1] != 0.25 {
		t.Fatalf("second chunk ok=%v %v", ok, chunk[0])
	}
	if m.Add("a", frame(0, 10)) {
		t.Fatal("non-roster participant accepted")
	}
	var f participantAudioSinkFramer
	for i := 0; i < FrameSamples/participantAudioMixChunkSamples-1; i++ {
		if _, ok := f.Push(make([]float32, participantAudioMixChunkSamples)); ok {
			t.Fatal("frame before enough samples")
		}
	}
	out, ok := f.Push(frame(1, participantAudioMixChunkSamples))
	if !ok || len(out) != FrameSamples || out[FrameSamples-1] != float32(participantAudioMixChunkSamples) || len(f.pending) != 0 {
		t.Fatalf("framer ok=%v len=%d pending=%d", ok, len(out), len(f.pending))
	}
}
