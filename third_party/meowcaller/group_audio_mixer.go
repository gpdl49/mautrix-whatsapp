package meowcaller

import (
	"slices"
	"sync"
)

const (
	participantAudioMixChunkSamples     = SampleRate / 100
	participantAudioMixerPrefillSamples = 2 * FrameSamples
	participantAudioMixerMaxSamples     = 4 * FrameSamples
)

// homestacks: a fixed buffer per participant, compacted in place, so a
// group call does not allocate per packet or per 10 ms chunk.
type participantAudioMixQueue struct {
	buf     [participantAudioMixerMaxSamples]float32
	n       int
	started bool
}

type participantAudioMixer struct {
	mu            sync.Mutex
	streams       map[string]*participantAudioMixQueue
	allowed       map[string]struct{}
	rosterApplied bool

	// homestacks: per-chunk scratch, reused under mu.
	ids   []string
	mixed [participantAudioMixChunkSamples]float32
}

type participantAudioSinkFramer struct {
	pending []float32
}

func newParticipantAudioMixer() *participantAudioMixer {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L29-L38
	// NOT VALIDATED: validated once live group-call playout includes every connected remote participant.
	return &participantAudioMixer{
		streams: make(map[string]*participantAudioMixQueue),
		allowed: make(map[string]struct{}),
	}
}

func shouldStartParticipantMixing(activeParticipantIDs []string) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L24-L35
	return len(activeParticipantIDs) > 1
}

func (m *participantAudioMixer) Add(participantID string, pcm []float32) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L31-L37
	// NOT VALIDATED: validated once live group-call playout includes every connected remote participant.
	if participantID == "" || len(pcm) == 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rosterApplied {
		if _, ok := m.allowed[participantID]; !ok {
			return false
		}
	}
	queue := m.streams[participantID]
	if queue == nil {
		queue = &participantAudioMixQueue{}
		m.streams[participantID] = queue
	}
	if len(pcm) >= participantAudioMixerMaxSamples {
		queue.n = copy(queue.buf[:], pcm[len(pcm)-participantAudioMixerMaxSamples:])
		return true
	}
	if overflow := queue.n + len(pcm) - participantAudioMixerMaxSamples; overflow > 0 {
		queue.n = copy(queue.buf[:], queue.buf[overflow:queue.n])
	}
	queue.n += copy(queue.buf[queue.n:], pcm)
	return true
}

func (m *participantAudioMixer) Retain(participantIDs []string) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L35-L37
	// NOT VALIDATED: validated once a departed participant stops contributing to live playout.
	allowed := make(map[string]struct{}, len(participantIDs))
	for _, participantID := range participantIDs {
		if participantID != "" {
			allowed[participantID] = struct{}{}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.allowed = allowed
	m.rosterApplied = true
	for participantID := range m.streams {
		if _, ok := allowed[participantID]; !ok {
			delete(m.streams, participantID)
		}
	}
}

// MixChunk returns a buffer that is reused by the next call. homestacks
func (m *participantAudioMixer) MixChunk() ([]float32, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L31-L38
	// NOT VALIDATED: validated once two live remote speakers are simultaneously audible without extending playout duration.
	m.mu.Lock()
	defer m.mu.Unlock()

	participantIDs := m.ids[:0]
	for participantID := range m.streams {
		participantIDs = append(participantIDs, participantID)
	}
	slices.Sort(participantIDs)
	m.ids = participantIDs

	mixed := m.mixed[:]
	clear(mixed)
	contributed := false
	for _, participantID := range participantIDs {
		queue := m.streams[participantID]
		if !queue.started {
			if queue.n < participantAudioMixerPrefillSamples {
				continue
			}
			queue.started = true
		}
		if queue.n < participantAudioMixChunkSamples {
			queue.started = false
			continue
		}
		for i := range mixed {
			mixed[i] += queue.buf[i]
		}
		queue.n = copy(queue.buf[:], queue.buf[participantAudioMixChunkSamples:queue.n])
		contributed = true
	}
	if !contributed {
		return nil, false
	}
	for i, sample := range mixed {
		if sample > 1 {
			mixed[i] = 1
		} else if sample < -1 {
			mixed[i] = -1
		}
	}
	return mixed, true
}

func (f *participantAudioSinkFramer) Push(chunk []float32) ([]float32, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L20-L26
	// NOT VALIDATED: validated once live mixed playout reaches a public AudioSink in 960-sample frames.
	f.pending = append(f.pending, chunk...)
	if len(f.pending) < FrameSamples {
		return nil, false
	}
	// The sink may keep the frame, so it gets its own copy. homestacks: keep
	// the pending buffer and compact it in place.
	frame := append([]float32(nil), f.pending[:FrameSamples]...)
	f.pending = f.pending[:copy(f.pending, f.pending[FrameSamples:])]
	return frame, true
}
