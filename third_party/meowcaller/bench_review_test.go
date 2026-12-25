package meowcaller

// Review benchmarks for the per-frame (60 ms) and per-packet media paths.
// go test -run xxx -bench Review -benchmem .

import (
	"crypto/sha256"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/purpshell/meowcaller/mlow"
	"github.com/purpshell/meowcaller/rtp"
	"go.mau.fi/whatsmeow/types"
)

// reviewSpeech is a deterministic speech-like signal: a 120 Hz harmonic stack
// with a slow envelope plus low-level noise, so the encoder takes its voiced path.
func reviewSpeech(frames int) [][]float32 {
	rng := rand.New(rand.NewSource(1))
	out := make([][]float32, frames)
	n := 0
	for f := range out {
		pcm := make([]float32, FrameSamples)
		for i := range pcm {
			t := float64(n) / SampleRate
			env := 0.5 + 0.5*math.Sin(2*math.Pi*3*t)
			v := 0.0
			for h := 1; h <= 8; h++ {
				v += math.Sin(2*math.Pi*120*float64(h)*t) / float64(h)
			}
			pcm[i] = float32(0.25*env*v + 0.01*(rng.Float64()*2-1))
			n++
		}
		out[f] = pcm
	}
	return out
}

func reviewNoise(frames int) [][]float32 {
	rng := rand.New(rand.NewSource(2))
	out := make([][]float32, frames)
	for f := range out {
		pcm := make([]float32, FrameSamples)
		for i := range pcm {
			pcm[i] = float32(0.2 * (rng.Float64()*2 - 1))
		}
		out[f] = pcm
	}
	return out
}

func BenchmarkReviewMlowEncode(b *testing.B) {
	for _, tc := range []struct {
		name string
		in   [][]float32
	}{
		{"speech", reviewSpeech(50)},
		{"noise", reviewNoise(50)},
		{"silence", [][]float32{make([]float32, FrameSamples)}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			enc := mlow.NewMlowEncoder()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := enc.Encode(tc.in[i%len(tc.in)]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func reviewEncoded(in [][]float32) [][]byte {
	enc := mlow.NewMlowEncoder()
	out := make([][]byte, len(in))
	for i, f := range in {
		p, err := enc.Encode(f)
		if err != nil {
			panic(err)
		}
		out[i] = p
	}
	return out
}

func BenchmarkReviewMlowDecode(b *testing.B) {
	for _, tc := range []struct {
		name string
		in   [][]float32
	}{
		{"speech", reviewSpeech(50)},
		{"noise", reviewNoise(50)},
		{"silence", [][]float32{make([]float32, FrameSamples)}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			payloads := reviewEncoded(tc.in)
			dec := mlow.NewMlowDecoder()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if len(dec.Decode(payloads[i%len(payloads)])) == 0 {
					b.Fatal("no pcm")
				}
			}
		})
	}
}

func BenchmarkReviewProtectAudio(b *testing.B) {
	payload := reviewEncoded(reviewSpeech(4))[3]
	pipe, err := NewMediaPipeline(iota32(), creatorJID().String(), peerJID().String(), 0x1234, FrameSamples)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := pipe.ProtectAudio(payload); err != nil {
			b.Fatal(err)
		}
	}
}

// reviewRegistry builds a receive registry with n remote devices and, for each, a
// sender pipeline that produces packets the registry authenticates.
func reviewRegistry(tb testing.TB, n int) (*participantReceiveRegistry, []*MediaPipeline) {
	callID := "0123456789ABCDEF0123456789ABCDEF"
	self := creatorJID()
	first := types.JID{User: "300000000000000", Server: types.HiddenUserServer, Device: 1}
	r, err := newParticipantReceiveRegistry(callID, iota32(), self.String(), first.String(), nil)
	if err != nil {
		tb.Fatal(err)
	}
	update := groupCallUpdate{CallID: callID, TransactionID: 1}
	var jids []types.JID
	for i := 0; i < n; i++ {
		j := types.JID{User: fmt.Sprintf("3%014d", i), Server: types.HiddenUserServer, Device: 1}
		jids = append(jids, j)
		update.Participants = append(update.Participants, groupCallParticipant{
			JID: j.ToNonAD(), State: "connected",
			Devices: []groupCallDevice{{JID: j, PID: uint32(i + 2), HasPID: true}},
		})
	}
	if n > 1 {
		if err = r.ApplyGroupUpdate(update); err != nil {
			tb.Fatal(err)
		}
	}
	senders := make([]*MediaPipeline, 0, n)
	for i := 0; i < n; i++ {
		pid := rtp.FormatE2ESrtpParticipantID(jids[i].String())
		ssrc, err := rtp.DeriveWasmParticipantSsrc(callID, pid, 0)
		if err != nil {
			tb.Fatal(err)
		}
		p, err := NewMediaPipeline(iota32(), jids[i].String(), self.String(), ssrc, FrameSamples)
		if err != nil {
			tb.Fatal(err)
		}
		senders = append(senders, p)
	}
	return r, senders
}

// One inbound audio packet: header parse, WARP auth, AES-CTR, MLow decode.
func BenchmarkReviewDecodeAudioPacket(b *testing.B) {
	r, senders := reviewRegistry(b, 1)
	payloads := reviewEncoded(reviewSpeech(50))
	packets := make([][]byte, 4096)
	for i := range packets {
		p, err := senders[0].ProtectAudio(payloads[i%len(payloads)])
		if err != nil {
			b.Fatal(err)
		}
		packets[i] = p
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%len(packets) == 0 && i > 0 {
			b.StopTimer()
			r, senders = reviewRegistry(b, 1)
			for j := range packets {
				packets[j], _ = senders[0].ProtectAudio(payloads[j%len(payloads)])
			}
			b.StartTimer()
		}
		if _, ok := r.DecodeAudio(packets[i%len(packets)]); !ok {
			b.Fatal("not decoded")
		}
	}
}

// The receive loop calls ActiveReceiverSnapshot once for EVERY relay packet
// (engine_media.go:947), including STUN pongs and RTCP.
func BenchmarkReviewActiveReceiverSnapshot(b *testing.B) {
	for _, n := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("participants=%d", n), func(b *testing.B) {
			r, _ := reviewRegistry(b, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				gen, active := r.ActiveReceiverSnapshot()
				_, _ = gen, active
			}
		})
	}
}

// The diag map literals the receive loop builds for one decoded audio packet
// with diagnostics off (nil recorder): engine_media.go:979,1240,1245,1249.
func BenchmarkReviewDiagOffPerAudioPacket(b *testing.B) {
	c := &Client{}
	pcm := reviewSpeech(1)[0]
	audio := decodedParticipantAudio{ParticipantID: "300000000000000:1@lid", PID: 3, HasPID: true, SSRC: 7, Timestamp: 9, PCM: pcm}
	vh := rtp.RtpHeader{SequenceNumber: 5, PayloadType: 120}
	n := 80
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.diag.Emit("relay", map[string]any{
			"event": "packet_in", "bytes": n, "is_rtp": true,
			"group_wrapped": false, "group_header_bytes": n - 80,
		})
		c.diag.Emit("rtp", map[string]any{
			"event": "in", "ssrc": audio.SSRC, "seq": vh.SequenceNumber,
			"ts": audio.Timestamp, "pt": vh.PayloadType, "marker": vh.Marker,
			"participant_id": audio.ParticipantID, "pid": audio.PID, "has_pid": audio.HasPID,
		})
		c.diag.Emit("srtp", map[string]any{
			"event": "frame_authenticated", "ssrc": audio.SSRC, "seq": vh.SequenceNumber,
			"participant_id": audio.ParticipantID, "pid": audio.PID, "has_pid": audio.HasPID,
		})
		c.diag.Emit("media_in", map[string]any{
			"seq": vh.SequenceNumber, "samples": len(audio.PCM),
			"pcm_rms": rmsFloat32(audio.PCM), "participant_id": audio.ParticipantID,
		})
	}
}

// One 60 ms period of group mixing: every participant adds a 960-sample frame,
// then the 10 ms ticker mixes six chunks and frames them for the sink.
func BenchmarkReviewGroupMix60ms(b *testing.B) {
	for _, n := range []int{2, 8, 31} {
		b.Run(fmt.Sprintf("speakers=%d", n), func(b *testing.B) {
			m := newParticipantAudioMixer()
			ids := make([]string, n)
			for i := range ids {
				ids[i] = fmt.Sprintf("3%014d:1@lid", i)
			}
			m.Retain(ids)
			pcm := reviewSpeech(1)[0]
			var framer participantAudioSinkFramer
			for w := 0; w < 3; w++ {
				for _, id := range ids {
					m.Add(id, pcm)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for _, id := range ids {
					m.Add(id, pcm)
				}
				for k := 0; k < 6; k++ {
					if chunk, ok := m.MixChunk(); ok {
						framer.Push(chunk)
					}
				}
			}
		})
	}
}

// Whole inbound group period: 31 remote speakers each deliver one packet per
// 60 ms, through DecodeAudio (auth + decrypt + MLow) into the mixer.
func BenchmarkReviewGroupReceive60ms(b *testing.B) {
	for _, n := range []int{2, 8, 31} {
		b.Run(fmt.Sprintf("speakers=%d", n), func(b *testing.B) {
			payloads := reviewEncoded(reviewSpeech(50))
			const pre = 512
			build := func() (*participantReceiveRegistry, [][][]byte) {
				r, senders := reviewRegistry(b, n)
				pk := make([][][]byte, pre)
				for i := range pk {
					pk[i] = make([][]byte, n)
					for s := range senders {
						pk[i][s], _ = senders[s].ProtectAudio(payloads[(i+s)%len(payloads)])
					}
				}
				return r, pk
			}
			r, pk := build()
			m := newParticipantAudioMixer()
			m.Retain(r.ActiveParticipantIDs())
			var framer participantAudioSinkFramer
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if i%pre == 0 && i > 0 {
					b.StopTimer()
					r, pk = build()
					b.StartTimer()
				}
				for s := 0; s < n; s++ {
					r.ActiveReceiverSnapshot()
					audio, ok := r.DecodeAudio(pk[i%pre][s])
					if !ok {
						b.Fatal("not decoded")
					}
					m.Add(audio.ParticipantID, audio.PCM)
				}
				for k := 0; k < 6; k++ {
					if chunk, ok := m.MixChunk(); ok {
						framer.Push(chunk)
					}
				}
			}
		})
	}
}

// Outbound 60 ms frame: MLow encode + protect, as the send loop does.
func BenchmarkReviewSendFrame(b *testing.B) {
	in := reviewSpeech(50)
	enc := mlow.NewMlowEncoder()
	pipe, err := NewMediaPipeline(iota32(), creatorJID().String(), peerJID().String(), 0x1234, FrameSamples)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frame := in[i%len(in)]
		payload, err := enc.Encode(frame)
		if err != nil {
			b.Fatal(err)
		}
		if _, err = pipe.ProtectAudio(payload); err != nil {
			b.Fatal(err)
		}
		_ = rmsFloat32(frame)
	}
}

// TestReviewEncoderDigest prints a digest of the encoder output for a fixed
// input; run before and after an encoder optimisation to check bit-exactness.
func TestReviewEncoderDigest(t *testing.T) {
	h := sha256.New()
	enc := mlow.NewMlowEncoder()
	in := append(append(reviewSpeech(150), reviewNoise(100)...), make([]float32, FrameSamples))
	in = append(in, reviewSpeech(50)...)
	for _, f := range in {
		out, err := enc.Encode(f)
		if err != nil {
			t.Fatal(err)
		}
		h.Write(out)
		h.Write([]byte{0xff})
	}
	t.Logf("encoder digest %x", h.Sum(nil))
}
