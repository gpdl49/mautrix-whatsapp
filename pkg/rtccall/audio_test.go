package rtccall

import (
	"context"
	"io"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/pion/opus"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func tone(hz float64, frames int) [][]float32 {
	out := make([][]float32, frames)
	for f := range out {
		out[f] = make([]float32, callmedia.FrameSamples)
		for i := range out[f] {
			n := float64(f*callmedia.FrameSamples + i)
			out[f][i] = float32(0.3 * math.Sin(2*math.Pi*hz*n/callmedia.SampleRate))
		}
	}
	return out
}

func encodeAll(t *testing.T, frames [][]float32) [][]byte {
	t.Helper()
	enc, err := newEncoder()
	if err != nil {
		t.Fatal(err)
	}
	out := make([][]byte, len(frames))
	for i, f := range frames {
		if out[i], err = enc.encode(f); err != nil {
			t.Fatal(err)
		}
		if got := packetTicks(out[i]); got != frameTicks {
			t.Fatalf("packet lasts %d ticks", got)
		}
	}
	return out
}

// feed plays packets into a buffer on a virtual clock, one every 20 ms delayed
// by delay (negative for lost), and returns what comes out.
func feed(t *testing.T, packets [][]byte, delay func(i int) time.Duration, ts func(i int) uint32, frames int) (*jitterBuffer, []float32) {
	t.Helper()
	j, err := newJitterBuffer()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1000, 0)
	sent := make([]bool, len(packets))
	var pcm []float32
	for f := range frames {
		now := start.Add(time.Duration(f) * frameTime)
		for i := range packets {
			if d := delay(i); !sent[i] && d >= 0 && !start.Add(time.Duration(i)*frameTime+d).After(now) {
				sent[i] = true
				j.push(uint16(65500+i), ts(i), packets[i], now)
			}
		}
		out := make([]float32, callmedia.FrameSamples)
		j.mix(out, now)
		pcm = append(pcm, out...)
	}
	return j, pcm
}

func linear(i int) uint32 { return math.MaxUint32 - 10*frameTicks + uint32(i)*frameTicks }

func TestToneSurvivesCodecAndJitter(t *testing.T) {
	packets := encodeAll(t, tone(440, 200))
	for name, delay := range map[string]func(int) time.Duration{
		"smooth":    func(int) time.Duration { return 0 },
		"jitter":    func(i int) time.Duration { return time.Duration(i*7%3) * 20 * time.Millisecond },
		"reordered": func(i int) time.Duration { return time.Duration(i%2) * 40 * time.Millisecond },
	} {
		t.Run(name, func(t *testing.T) {
			_, pcm := feed(t, packets, delay, linear, 200)
			share, rms := toneShare(pcm[callmedia.SampleRate/5:], 440)
			if share < 0.99 || math.Abs(rms-0.212) > 0.01 {
				t.Errorf("tone share %.3f, rms %.3f", share, rms)
			}
		})
	}
}

func TestLossIsConcealed(t *testing.T) {
	packets := encodeAll(t, tone(440, 200))
	j, pcm := feed(t, packets, func(i int) time.Duration {
		if i%20 == 10 {
			return -1
		}
		return 0
	}, linear, 200)
	if share, rms := toneShare(pcm[callmedia.SampleRate/5:], 440); share < 0.9 || rms < 0.17 {
		t.Errorf("tone share %.3f, rms %.3f", share, rms)
	}
	if n := len(j.packets); n > 4 {
		t.Errorf("%d packets left over: loss added delay", n)
	}
}

func TestPauseIsSilentAndAddsNoDelay(t *testing.T) {
	packets := encodeAll(t, tone(440, 100))
	// Half a second passes in the middle without packets, as with DTX.
	const at, gap = 50, 25
	j, pcm := feed(t, packets,
		func(i int) time.Duration {
			if i >= at {
				return gap * frameTime
			}
			return 0
		},
		func(i int) uint32 {
			if i >= at {
				i += gap
			}
			return linear(i)
		}, 100+gap)
	mid := pcm[(at+10)*callmedia.FrameSamples : (at+gap)*callmedia.FrameSamples]
	if _, rms := toneShare(mid, 440); rms > 0.001 {
		t.Errorf("the pause is not silent: %f", rms)
	}
	if share, _ := toneShare(pcm[(at+gap+10)*callmedia.FrameSamples:], 440); share < 0.99 {
		t.Errorf("tone share after the pause: %.3f", share)
	}
	if n := len(j.packets); n > 4 {
		t.Errorf("%d packets left over: the pause added delay", n)
	}
}

func TestDelayIsBounded(t *testing.T) {
	packets := encodeAll(t, tone(440, 300))
	j, _ := newJitterBuffer()
	for i, p := range packets { // nobody reads for six seconds
		j.push(uint16(i), linear(i), p, time.Unix(0, 0))
		if span := j.packets[len(j.packets)-1].ts - j.packets[0].ts; int32(span) > ticks(jitterMax) {
			t.Fatalf("buffered %d ticks", span)
		}
	}
}

func TestSenderClockRestart(t *testing.T) {
	packets := encodeAll(t, tone(440, 200))
	_, pcm := feed(t, packets, func(int) time.Duration { return 0 }, func(i int) uint32 {
		if i >= 100 {
			return uint32(i) * frameTicks
		}
		return 1<<31 + uint32(i)*frameTicks
	}, 200)
	if share, rms := toneShare(pcm[110*callmedia.FrameSamples:], 440); share < 0.99 || rms < 0.2 {
		t.Errorf("tone share %.3f, rms %.3f", share, rms)
	}
}

func TestGarbagePackets(t *testing.T) {
	good := encodeAll(t, tone(440, 100))
	rng := rand.New(rand.NewPCG(1, 2))
	j, _ := newJitterBuffer()
	now := time.Unix(0, 0)
	peak := 0.0
	mix := func() {
		out := make([]float32, callmedia.FrameSamples)
		j.mix(out, now)
		peak = 0
		for _, s := range out {
			if v := math.Abs(float64(s)); !(v <= maxSample) {
				t.Fatalf("a sample of %f got through", s)
			} else {
				peak = max(peak, v)
			}
		}
	}
	for i := range 20000 {
		p := make([]byte, rng.IntN(200))
		for k := range p {
			p[k] = byte(rng.Uint32())
		}
		if i%3 == 0 { // a real packet with some bytes changed
			p = append([]byte(nil), good[i%len(good)]...)
			for range 1 + rng.IntN(5) {
				p[rng.IntN(len(p))] = byte(rng.Uint32())
			}
		}
		j.push(uint16(i), uint32(i)*frameTicks, p, now)
		mix()
		now = now.Add(frameTime)
	}
	for i, p := range good {
		j.push(uint16(20000+i), uint32(20000+i)*frameTicks, p, now)
		mix()
		now = now.Add(frameTime)
	}
	if peak < 0.2 || peak > 0.4 {
		t.Errorf("good audio after garbage peaks at %f", peak)
	}
}

// Audio above 8 kHz must be removed, not folded down into the band.
func TestDecoderDoesNotAlias(t *testing.T) {
	enc, err := opus.NewEncoder(opus.WithApplication(opus.ApplicationAudio), opus.WithBitrate(96000), opus.WithBandwidth(opus.BandwidthFullband))
	if err != nil {
		t.Fatal(err)
	}
	dec, _ := newDecoder()
	var pcm []float32
	buf := make([]byte, 1500)
	for f := range 100 {
		in := make([]float32, frameTicks)
		for i := range in {
			in[i] = float32(0.3 * math.Sin(2*math.Pi*10000*float64(f*frameTicks+i)/rtpRate))
		}
		n, err := enc.EncodeFloat32(in, buf)
		if err != nil {
			t.Fatal(err)
		}
		out, err := dec.decode(buf[:n])
		if err != nil {
			t.Fatal(err)
		}
		pcm = append(pcm, out...)
	}
	if _, rms := toneShare(pcm[3200:], 6000); rms > 0.01 {
		t.Errorf("a 10 kHz tone came through at rms %.3f", rms)
	}
}

func TestSendQueue(t *testing.T) {
	var q sendQueue
	frame := func(v float32) []float32 {
		f := make([]float32, callmedia.FrameSamples)
		f[0] = v
		return f
	}
	if q.pop() != nil {
		t.Error("empty queue returned audio")
	}
	q.push(frame(1))
	if q.pop() != nil {
		t.Error("started before it had some reserve")
	}
	reused := frame(2)
	q.push(reused)
	reused[0] = 99 // the caller may reuse its slice
	if a, b := q.pop(), q.pop(); a[0] != 1 || b[0] != 2 {
		t.Errorf("got %v, %v", a[0], b[0])
	}
	for i := range 20 {
		q.push(frame(float32(i)))
	}
	if len(q.frames) != sendMax || q.pop()[0] != 20-sendMax {
		t.Error("did not drop the oldest")
	}
}

func TestReceiverPacesAndEnds(t *testing.T) {
	r := newReceiver()
	done := make(chan struct{})
	start := time.Now()
	for range 26 {
		f, err := r.read(context.Background(), done)
		if err != nil || len(f) != callmedia.FrameSamples {
			t.Fatal(len(f), err)
		}
	}
	if took := time.Since(start); took < 480*time.Millisecond || took > 650*time.Millisecond {
		t.Errorf("25 frames took %s", took)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.read(ctx, done); err != context.Canceled && err != nil {
		t.Error(err)
	}
	close(done)
	if _, err := r.read(context.Background(), done); err != io.EOF {
		t.Error(err)
	}
}

func TestPacketTicks(t *testing.T) {
	for _, tc := range []struct {
		packet []byte
		want   uint32
	}{
		{nil, 0},
		{[]byte{1 << 3, 0}, 960},     // SILK 20 ms
		{[]byte{3 << 3, 0}, 2880},    // SILK 60 ms
		{[]byte{15<<3 | 1, 0}, 1920}, // two hybrid 20 ms frames
		{[]byte{16 << 3, 0}, 120},    // CELT 2.5 ms
		{[]byte{31<<3 | 3, 6}, 5760}, // six CELT 20 ms frames
		{[]byte{31<<3 | 3, 7}, 0},    // 140 ms is not allowed
		{[]byte{31<<3 | 3}, 0},       // the count is missing
	} {
		if got := packetTicks(tc.packet); got != tc.want {
			t.Errorf("%v: %d, want %d", tc.packet, got, tc.want)
		}
	}
}
