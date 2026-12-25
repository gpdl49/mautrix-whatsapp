// homestacks: group roster limits. See README.homestacks.md.
package meowcaller

import (
	"fmt"
	"slices"

	"go.mau.fi/whatsmeow/types"
)

const (
	// maxGroupRosterDevices bounds the connected devices with a PID in one
	// roster update. Every one costs SRTP pipelines and a decoder. WhatsApp
	// group calls hold at most 32 people.
	maxGroupRosterDevices = 128
	// maxGroupRosterParticipants bounds the roster entries of any state.
	maxGroupRosterParticipants = 1024
	// maxPendingGroupEpochs bounds keys buffered ahead of their roster.
	maxPendingGroupEpochs = 8
)

func checkGroupRosterSize(update groupCallUpdate) error {
	if len(update.Participants) > maxGroupRosterParticipants {
		return fmt.Errorf("meowcaller: group roster has %d participants, limit %d", len(update.Participants), maxGroupRosterParticipants)
	}
	devices := 0
	for _, participant := range update.Participants {
		if participant.State != "connected" {
			continue
		}
		for _, device := range participant.Devices {
			if device.HasPID {
				devices++
			}
		}
	}
	if devices > maxGroupRosterDevices {
		return fmt.Errorf("meowcaller: group roster has %d connected devices, limit %d", devices, maxGroupRosterDevices)
	}
	return nil
}

// ssrcCollides reports whether any SSRC of receiver is already taken in this
// update, or repeats within the receiver.
func (p *preparedParticipantReceiveUpdate) ssrcCollides(receiver *participantAudioReceiver) bool {
	if _, ok := p.bySSRC[receiver.ssrc]; ok {
		return true
	}
	if _, ok := p.byVideoSSRC[receiver.videoSSRC]; ok {
		return true
	}
	if _, ok := p.byAppDataSSRC[receiver.appDataSSRC]; ok {
		return true
	}
	for i, streamSSRC := range receiver.streamSSRCs {
		if _, ok := p.bySRTCPSSRC[streamSSRC]; ok || slices.Contains(receiver.streamSSRCs[:i], streamSSRC) {
			return true
		}
	}
	return false
}

// makeRoomForPendingEpoch drops the oldest buffered epoch when the buffer is
// full and transactionID is newer. Called with r.mu held.
func (r *participantReceiveRegistry) makeRoomForPendingEpoch(transactionID uint32) bool {
	if len(r.pendingEpochs) < maxPendingGroupEpochs {
		return true
	}
	oldest, first := uint32(0), true
	for id := range r.pendingEpochs {
		if first || id < oldest {
			oldest, first = id, false
		}
	}
	if transactionID < oldest {
		return false
	}
	clear(r.pendingEpochs[oldest])
	delete(r.pendingEpochs, oldest)
	return true
}

// rosterUpdateAllowed: WhatsApp's call service may change the roster freely.
// The creator is another participant, so its updates may only repeat devices
// and PIDs the service has already put in the roster, never add one.
func (d *Direct) rosterUpdateAllowed(m *engineCall, callID string, from types.JID, update groupCallUpdate) bool {
	if from.ToNonAD() == GroupServiceJID(callID) {
		return true
	}
	e := d.client.eng
	e.mu.Lock()
	defer e.mu.Unlock()
	current := m.groupUpdate
	if current == nil {
		return false
	}
	known := make(map[types.JID]uint32)
	for _, participant := range current.Participants {
		for _, device := range participant.Devices {
			if device.HasPID {
				known[device.JID] = device.PID
			}
		}
	}
	for _, participant := range update.Participants {
		for _, device := range participant.Devices {
			if !device.HasPID {
				continue
			}
			if pid, ok := known[device.JID]; !ok || pid != device.PID {
				return false
			}
		}
	}
	return true
}
