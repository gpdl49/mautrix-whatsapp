package rtccall

// Review benchmarks for the per-frame and per-packet paths. Run with:
//
//	go test -tags goolm -run '^$' -bench Review -benchmem ./pkg/rtccall/

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"os/exec"
	"testing"
	"time"

	"github.com/pion/opus"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// reviewSpeech is a rough stand-in for a voice: a gliding harmonic source under
// a syllable envelope, with some noise. rate is the sample rate.
func reviewSpeech(rate, samples int) []float32 {
	rng := rand.New(rand.NewPCG(1, 2))
	out := make([]float32, samples)
	var phase float64
	for i := range out {
		t := float64(i) / float64(rate)
		f0 := 120 + 40*math.Sin(2*math.Pi*0.7*t)
		phase += 2 * math.Pi * f0 / float64(rate)
		var v float64
		for h := 1; h <= 20 && float64(h)*f0 < float64(rate)/2-500; h++ {
			formant := math.Exp(-math.Pow((float64(h)*f0-700-400*math.Sin(2*math.Pi*1.3*t))/500, 2)) +
				0.5*math.Exp(-math.Pow((float64(h)*f0-1800)/600, 2)) + 0.05
			v += formant * math.Sin(float64(h)*phase)
		}
		env := math.Max(0, math.Sin(2*math.Pi*3*t)) // three syllables a second
		v = 0.25*env*v + 0.02*(rng.Float64()*2-1)
		out[i] = float32(max(-1, min(1, v)))
	}
	return out
}

func reviewFrames(n int) [][]float32 {
	pcm := reviewSpeech(callmedia.SampleRate, n*callmedia.FrameSamples)
	out := make([][]float32, n)
	for i := range out {
		out[i] = pcm[i*callmedia.FrameSamples : (i+1)*callmedia.FrameSamples]
	}
	return out
}

// reviewLibopus encodes the stand-in voice with libopus as a browser would, and
// returns the packets. It skips without FFmpeg.
func reviewLibopus(b *testing.B, args ...string) [][]byte {
	b.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		b.Skip("ffmpeg unavailable")
	}
	pcm := reviewSpeech(48000, 48000*6)
	var raw bytes.Buffer
	_ = binary.Write(&raw, binary.LittleEndian, pcm)
	cmd := exec.Command("ffmpeg", append(append([]string{"-loglevel", "error", "-f", "f32le", "-ar", "48000", "-ac", "1", "-i", "-",
		"-c:a", "libopus", "-frame_duration", "20"}, args...), "-f", "ogg", "-")...)
	cmd.Stdin = &raw
	ogg, err := cmd.Output()
	if err != nil {
		b.Skipf("ffmpeg libopus: %v", err)
	}
	var packets [][]byte
	var cur []byte
	for page := 0; len(ogg) >= 27 && string(ogg[:4]) == "OggS"; page++ {
		segs := int(ogg[26])
		table := ogg[27 : 27+segs]
		body := ogg[27+segs:]
		for _, l := range table {
			cur = append(cur, body[:l]...)
			body = body[l:]
			if l < 255 {
				if page >= 2 { // skip OpusHead and OpusTags
					packets = append(packets, cur)
				}
				cur = nil
			}
		}
		ogg = body
	}
	if len(packets) < 100 {
		b.Fatalf("only %d packets", len(packets))
	}
	return packets
}

func BenchmarkReviewUpsample(b *testing.B) {
	frames := reviewFrames(250)
	var up upsampler
	var out [frameTicks]float32
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		up.process(frames[i%len(frames)], out[:])
	}
}

// One 20 ms frame towards Matrix: upsample to 48 kHz and encode.
func BenchmarkReviewEncode(b *testing.B) {
	frames := reviewFrames(250)
	enc, err := newEncoder()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, err = enc.encode(frames[i%len(frames)]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReviewEncodeComplexity(b *testing.B) {
	frames := reviewFrames(250)
	for _, c := range []int{0, 2, 5, 9, 10} {
		b.Run(string(rune('0'+c/10))+string(rune('0'+c%10)), func(b *testing.B) {
			e, err := opus.NewEncoder(opus.WithApplication(opus.ApplicationVoIP), opus.WithBitrate(opusBitrate), opus.WithComplexity(c))
			if err != nil {
				b.Fatal(err)
			}
			enc := &encoder{enc: e}
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if _, err = enc.encode(frames[i%len(frames)]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func reviewDecode(b *testing.B, packets [][]byte) {
	dec, err := newDecoder()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if i%len(packets) == 0 {
			if dec, err = newDecoder(); err != nil { // the stream is not a loop
				b.Fatal(err)
			}
		}
		if _, err = dec.decode(packets[i%len(packets)]); err != nil {
			b.Fatal(err)
		}
	}
}

// One 20 ms frame from Matrix, as encoded by this package (CELT).
func BenchmarkReviewDecodeOwn(b *testing.B) {
	enc, err := newEncoder()
	if err != nil {
		b.Fatal(err)
	}
	var packets [][]byte
	for _, f := range reviewFrames(250) {
		p, err := enc.encode(f)
		if err != nil {
			b.Fatal(err)
		}
		packets = append(packets, p)
	}
	reviewDecode(b, packets)
}

// One 20 ms frame from Matrix, as a browser's libopus encodes a voice.
func BenchmarkReviewDecodeLibopus(b *testing.B) {
	for _, mode := range []struct {
		name string
		args []string
	}{
		{"voip_24k", []string{"-application", "voip", "-b:a", "24k"}},
		{"voip_32k", []string{"-application", "voip", "-b:a", "32k"}},
		{"audio_48k", []string{"-application", "audio", "-b:a", "48k"}},
	} {
		b.Run(mode.name, func(b *testing.B) {
			packets := reviewLibopus(b, mode.args...)
			modes := map[byte]int{}
			for _, p := range packets {
				modes[p[0]>>3]++
			}
			b.Logf("TOC configs: %v", modes)
			reviewDecode(b, packets)
		})
	}
}

// The whole receive side for one frame: a packet into the jitter buffer, and a
// mixed frame out, as leg.ReadFrame does apart from waiting.
func BenchmarkReviewReceiveFrame(b *testing.B) {
	packets := reviewLibopus(b, "-application", "voip", "-b:a", "32k")
	r := newReceiver()
	t, err := r.add("TR_a", "id")
	if err != nil {
		b.Fatal(err)
	}
	r.allow(map[string]bool{"id": true})
	now := time.Unix(1000, 0)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		now = now.Add(frameTime)
		t.jitter.push(uint16(i), uint32(i)*frameTicks, packets[i%len(packets)], now)
		_ = r.frame(now)
	}
}

// Everything in the receive side but the codec.
func BenchmarkReviewJitterNoCodec(b *testing.B) {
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

func BenchmarkReviewSendQueue(b *testing.B) {
	var q sendQueue
	frame := make([]float32, callmedia.FrameSamples)
	b.ReportAllocs()
	for b.Loop() {
		q.push(frame)
		q.pop()
	}
}

// reviewPackets splits a picture into RTP packets the way an SFU delivers it.
func reviewPackets(vp8 bool, size, mtu int) []*rtp.Packet {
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
func BenchmarkReviewCameraRTP(b *testing.B) {
	for _, vp8 := range []bool{false, true} {
		name := "h264"
		if vp8 {
			name = "vp8"
		}
		b.Run(name, func(b *testing.B) {
			packets := reviewPackets(vp8, 6000, 1200)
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

// What sendLoop pays while there is nothing to send: ringing, a muted or
// silent WhatsApp side.
func BenchmarkReviewEncodeSilence(b *testing.B) {
	enc, err := newEncoder()
	if err != nil {
		b.Fatal(err)
	}
	silence := make([]float32, callmedia.FrameSamples)
	b.ReportAllocs()
	for b.Loop() {
		if _, err = enc.encode(silence); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReviewEncodeBitrate(b *testing.B) {
	frames := reviewFrames(250)
	for _, rate := range []int{32000, 48000, 64000} {
		b.Run(string(rune('0'+rate/10000))+string(rune('0'+rate/1000%10))+"k", func(b *testing.B) {
			e, err := opus.NewEncoder(opus.WithApplication(opus.ApplicationVoIP), opus.WithBitrate(rate), opus.WithComplexity(9))
			if err != nil {
				b.Fatal(err)
			}
			enc := &encoder{enc: e}
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if _, err = enc.encode(frames[i%len(frames)]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
