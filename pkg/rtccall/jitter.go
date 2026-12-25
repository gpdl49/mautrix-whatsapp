package rtccall

import (
	"sort"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const (
	// jitterTarget is how much audio is held back to ride out jitter.
	jitterTarget = 60 * time.Millisecond
	// jitterMax bounds the delay the buffer may build up.
	jitterMax = 200 * time.Millisecond
	// maxConceal is how many frames in a row are invented for lost audio.
	maxConceal = 3
	// maxGap is the longest pause played out as such. A bigger jump in
	// timestamps means the sender restarted its clock.
	maxGap = 2 * time.Second
	// maxJitterPackets bounds the packets held, as jitterMax only bounds
	// their timestamps: 200 ms of 2.5 ms Opus frames is 80.
	maxJitterPackets = 100
)

func ticks(d time.Duration) int32 { return int32(d * rtpRate / time.Second) }

type rtpPacket struct {
	seq     uint16
	ts      uint32
	dur     uint32
	payload []byte
}

// jitterBuffer turns the RTP packets of one track into evenly spaced frames.
//
// Playout follows the RTP timestamps. It starts jitterTarget after the first
// packet, and starts over like that whenever the buffer runs dry, so a pause,
// whether from silence suppression or the network, never adds lasting delay.
type jitterBuffer struct {
	mu      sync.Mutex
	dec     *decoder
	packets []rtpPacket // by timestamp
	pcm     []float32   // decoded, not yet played

	playing   bool
	firstAt   time.Time // arrival of the first packet since the buffer ran dry
	next      uint32    // timestamp due next
	lastSeq   uint16    // of the last packet played
	hasSeq    bool
	concealed int
}

func newJitterBuffer() (*jitterBuffer, error) {
	dec, err := newDecoder()
	if err != nil {
		return nil, err
	}
	return &jitterBuffer{dec: dec}, nil
}

func (j *jitterBuffer) push(seq uint16, ts uint32, payload []byte, now time.Time) {
	dur := packetTicks(payload)
	if dur == 0 {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if len(j.packets) > 0 {
		if jump := int32(ts - j.packets[len(j.packets)-1].ts); jump > ticks(maxGap) || jump < -ticks(maxGap) {
			j.reset()
		}
	} else if j.playing {
		if jump := int32(ts - j.next); jump > ticks(maxGap) || jump < -ticks(maxGap) {
			j.reset()
		}
	}
	if j.playing && int32(ts-j.next) < 0 {
		return // too late
	}
	i := sort.Search(len(j.packets), func(i int) bool { return int32(j.packets[i].ts-ts) >= 0 })
	if i < len(j.packets) && j.packets[i].ts == ts {
		return // duplicate
	}
	if len(j.packets) == 0 && !j.playing {
		j.firstAt = now
	}
	j.packets = append(j.packets, rtpPacket{})
	copy(j.packets[i+1:], j.packets[i:])
	j.packets[i] = rtpPacket{seq, ts, dur, append([]byte(nil), payload...)}

	// Bound the delay even if nobody is reading.
	last := j.packets[len(j.packets)-1]
	if int32(last.ts+last.dur-j.packets[0].ts) > ticks(jitterMax) || len(j.packets) > maxJitterPackets {
		drop := max(0, len(j.packets)-maxJitterPackets/2)
		for int32(last.ts+last.dur-j.packets[drop].ts) > ticks(jitterTarget) && drop < len(j.packets)-1 {
			drop++
		}
		j.packets = append(j.packets[:0], j.packets[drop:]...)
		j.next, j.hasSeq, j.concealed = j.packets[0].ts, false, 0
	}
}

func (j *jitterBuffer) reset() {
	j.packets, j.pcm = nil, nil
	j.playing, j.hasSeq, j.concealed = false, false, 0
}

// mix adds the next frame to out.
func (j *jitterBuffer) mix(out []float32, now time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for len(j.pcm) < len(out) {
		if !j.advance(now) {
			break
		}
	}
	n := min(len(j.pcm), len(out))
	for i, s := range j.pcm[:n] {
		out[i] += s
	}
	j.pcm = append(j.pcm[:0], j.pcm[n:]...)
}

// advance appends some audio to pcm. It returns false if there is none to play.
func (j *jitterBuffer) advance(now time.Time) bool {
	if !j.playing {
		if len(j.packets) == 0 {
			return false
		}
		last := j.packets[len(j.packets)-1]
		if int32(last.ts+last.dur-j.packets[0].ts) < ticks(jitterTarget) && now.Sub(j.firstAt) < jitterTarget {
			return false
		}
		j.playing, j.hasSeq, j.concealed, j.next = true, false, 0, j.packets[0].ts
	}
	if len(j.packets) == 0 {
		// Dry. Cover the first moments in case it is loss, then start over.
		if j.concealed < maxConceal && j.hasSeq {
			j.concealFrame()
			// The next packet to arrive is played after a new wait, whatever
			// its timestamp, so next only has to stay out of its way.
			return true
		}
		j.playing = false
		return false
	}
	head := j.packets[0]
	if gap := int32(head.ts - j.next); gap > 0 {
		if j.hasSeq && head.seq == j.lastSeq+1 {
			// Nothing was lost: the sender paused.
			n := min(int(gap)/rtpPerSample, callmedia.FrameSamples)
			j.pcm = append(j.pcm, make([]float32, n)...)
			j.next += uint32(n * rtpPerSample)
			if n == 0 {
				j.next = head.ts
			}
			return true
		}
		if j.concealed < maxConceal {
			j.concealFrame()
		} else {
			j.pcm = append(j.pcm, make([]float32, callmedia.FrameSamples)...)
		}
		j.next += frameTicks
		if int32(head.ts-j.next) < 0 {
			j.next = head.ts
		}
		return true
	}
	j.packets = append(j.packets[:0], j.packets[1:]...)
	pcm, err := j.dec.decode(head.payload)
	if err != nil {
		pcm = make([]float32, head.dur/rtpPerSample)
		if dec, newErr := newDecoder(); newErr == nil {
			j.dec = dec // its state cannot be trusted any more
		}
	}
	j.pcm = append(j.pcm, pcm...)
	j.next, j.lastSeq, j.hasSeq, j.concealed = head.ts+head.dur, head.seq, true, 0
	return true
}

func (j *jitterBuffer) concealFrame() {
	j.concealed++
	pcm, err := j.dec.conceal()
	if err != nil {
		pcm = make([]float32, callmedia.FrameSamples)
	}
	j.pcm = append(j.pcm, pcm...)
}
