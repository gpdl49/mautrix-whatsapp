package rtccall

import (
	"errors"
	"fmt"
	"math"

	"github.com/pion/opus"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const (
	rtpRate      = 48000 // the RTP clock of Opus, whatever the audio bandwidth
	rtpPerSample = rtpRate / callmedia.SampleRate
	frameTicks   = callmedia.FrameSamples * rtpPerSample

	// The pure Go encoder only has the CELT mode at 48 kHz, which needs more
	// bits than libopus for the same quality. See the package documentation.
	opusBitrate = 64000
	// maxOpusFrame is the longest packet Opus allows, 120 ms.
	maxOpusFrame = callmedia.SampleRate * 120 / 1000
)

// upsampler converts 16 kHz to 48 kHz with a linear-phase low-pass filter. It
// delays the audio by about 1 ms.
type upsampler struct {
	history [upTaps/rtpPerSample + 1]float32 // latest input samples, newest last
}

const upTaps = 95

var upFilter = func() (h [upTaps]float32) {
	const cutoff = 7600.0 / (rtpRate / 2)
	var sum float64
	var t [upTaps]float64
	for i := range t {
		x := float64(i) - (upTaps-1)/2.0
		v := cutoff
		if x != 0 {
			v = math.Sin(math.Pi*cutoff*x) / (math.Pi * x)
		}
		phase := 2 * math.Pi * float64(i) / (upTaps - 1)
		t[i] = v * (0.42 - 0.5*math.Cos(phase) + 0.08*math.Cos(2*phase)) // Blackman
		sum += t[i]
	}
	for i := range h {
		h[i] = float32(t[i] / sum * rtpPerSample)
	}
	return
}()

func (u *upsampler) process(in, out []float32) {
	n := len(u.history)
	for i, sample := range in {
		copy(u.history[:], u.history[1:])
		u.history[n-1] = sample
		for phase := range rtpPerSample {
			var acc float32
			for k, j := phase, n-1; k < upTaps && j >= 0; k, j = k+rtpPerSample, j-1 {
				acc += upFilter[k] * u.history[j]
			}
			out[i*rtpPerSample+phase] = acc
		}
	}
}

type encoder struct {
	up  upsampler
	enc *opus.Encoder
	pcm [frameTicks]float32
	buf [1500]byte
}

func newEncoder() (*encoder, error) {
	enc, err := opus.NewEncoder(opus.WithApplication(opus.ApplicationVoIP), opus.WithBitrate(opusBitrate), opus.WithComplexity(9))
	if err != nil {
		return nil, err
	}
	return &encoder{enc: enc}, nil
}

// encode returns a packet the caller owns.
func (e *encoder) encode(frame []float32) (packet []byte, err error) {
	defer catch(&err)
	e.up.process(frame, e.pcm[:])
	n, err := e.enc.EncodeFloat32(e.pcm[:], e.buf[:])
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), e.buf[:n]...), nil
}

type decoder struct {
	dec opus.Decoder
	out [maxOpusFrame]float32
	plc [callmedia.FrameSamples]int16
}

func newDecoder() (*decoder, error) {
	dec, err := opus.NewDecoderWithOutput(callmedia.SampleRate, 1)
	if err != nil {
		return nil, err
	}
	return &decoder{dec: dec}, nil
}

// decode returns 16 kHz mono samples, valid until the next call.
func (d *decoder) decode(packet []byte) (pcm []float32, err error) {
	defer catch(&err)
	n, err := d.dec.DecodeToFloat32(packet, d.out[:])
	if err != nil {
		return nil, err
	}
	for _, s := range d.out[:n] {
		// A corrupt packet can leave the decoder's predictor far out of range,
		// and it takes a long time to come back by itself.
		if !(s > -maxSample && s < maxSample) { // also catches NaN
			return nil, errBadAudio
		}
	}
	return d.out[:n], nil
}

// conceal invents one frame to cover a lost packet.
func (d *decoder) conceal() (pcm []float32, err error) {
	defer catch(&err)
	if err = d.dec.DecodePLC(d.plc[:]); err != nil {
		return nil, err
	}
	for i, s := range d.plc {
		d.out[i] = float32(s) / 32768
	}
	return d.out[:len(d.plc)], nil
}

// maxSample leaves room for the overshoot of loud but valid audio.
const maxSample = 2

var (
	errCodecPanic = errors.New("codec panic")
	errBadAudio   = errors.New("decoded audio is out of range")
)

// catch turns a panic on a malformed packet into an error. Packets come from
// other people, and a panic would take down every login of the bridge.
func catch(err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("%w: %v", errCodecPanic, r)
	}
}

// packetTicks returns the duration of an Opus packet in RTP clock ticks, or
// zero if it is malformed (RFC 6716, section 3.1).
func packetTicks(p []byte) uint32 {
	if len(p) == 0 {
		return 0
	}
	config := p[0] >> 3
	var frame uint32
	switch {
	case config < 12: // SILK: 10, 20, 40, 60 ms
		frame = [4]uint32{480, 960, 1920, 2880}[config&3]
	case config < 16: // hybrid: 10, 20 ms
		frame = [2]uint32{480, 960}[config&1]
	default: // CELT: 2.5, 5, 10, 20 ms
		frame = 120 << (config & 3)
	}
	count := uint32(1)
	switch p[0] & 3 {
	case 1, 2:
		count = 2
	case 3:
		if len(p) < 2 {
			return 0
		}
		count = uint32(p[1] & 0x3f)
	}
	if ticks := frame * count; ticks <= maxOpusFrame*rtpPerSample {
		return ticks
	}
	return 0
}
