package meowcaller

import (
	"strconv"
	"testing"

	"go.mau.fi/whatsmeow/types"

	"github.com/purpshell/meowcaller/rtp"
)

func rosterDevice(i int) types.JID {
	return types.JID{User: "4" + strconv.Itoa(100000000+i), Server: types.HiddenUserServer, Device: 1}
}

func rosterUpdate(callID string, tx uint32, devices ...int) groupCallUpdate {
	u := groupCallUpdate{CallID: callID, TransactionID: tx}
	for _, i := range devices {
		j := rosterDevice(i)
		u.Participants = append(u.Participants, groupCallParticipant{JID: j.ToNonAD(), State: "connected",
			Devices: []groupCallDevice{{JID: j, PID: uint32(i + 2), HasPID: true}}})
	}
	return u
}

func rosterRegistry(t *testing.T, callID string) *participantReceiveRegistry {
	t.Helper()
	first := types.JID{User: "300000000000000", Server: types.HiddenUserServer, Device: 1}
	r, err := newParticipantReceiveRegistry(callID, iota32(), creatorJID().String(), first.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Formerly a review finding: a 1000-device roster was accepted, costing
// pipelines and a decoder for each.
func TestGroupRosterSizeIsCapped(t *testing.T) {
	const callID = "1123456789ABCDEF0123456789ABCDEF"
	r := rosterRegistry(t, callID)
	devices := make([]int, maxGroupRosterDevices+1)
	for i := range devices {
		devices[i] = i
	}
	if err := r.ApplyGroupUpdate(rosterUpdate(callID, 1, devices...)); err == nil {
		t.Fatal("oversized roster accepted")
	}
	if err := r.ApplyGroupUpdate(rosterUpdate(callID, 2, devices[:31]...)); err != nil {
		t.Fatalf("31-device roster rejected: %v", err)
	}
	if got := len(r.ActiveParticipantIDs()); got != 31 {
		t.Fatalf("%d receivers", got)
	}
}

func TestGroupRosterSSRCCollisionSkipsOneDevice(t *testing.T) {
	const callID = "1123456789ABCDEF0123456789ABCDEF"
	r := rosterRegistry(t, callID)
	if err := r.ApplyGroupUpdate(rosterUpdate(callID, 1, 0, 1)); err != nil {
		t.Fatal(err)
	}
	idA := rtp.FormatE2ESrtpParticipantID(rosterDevice(0).String())
	idB := rtp.FormatE2ESrtpParticipantID(rosterDevice(1).String())
	r.mu.Lock()
	r.byDeviceID[idB].ssrc = r.byDeviceID[idA].ssrc // force a collision
	r.mu.Unlock()
	if err := r.ApplyGroupUpdate(rosterUpdate(callID, 2, 0, 1, 2)); err != nil {
		t.Fatalf("one collision rejected the roster: %v", err)
	}
	ids := r.ActiveParticipantIDs()
	if len(ids) != 2 {
		t.Fatalf("receivers %v", ids)
	}
	for _, id := range ids {
		if id == idB {
			t.Fatal("colliding device kept")
		}
	}
}

func TestGroupPendingEpochsAreBounded(t *testing.T) {
	const callID = "1123456789ABCDEF0123456789ABCDEF"
	r := rosterRegistry(t, callID)
	key := make([]byte, 32)
	for tx := uint32(10); tx < 10+3*maxPendingGroupEpochs; tx++ {
		key[0] = byte(tx)
		if err := r.ApplyGroupRawEpoch(tx, key); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(r.pendingEpochs); n != maxPendingGroupEpochs {
		t.Fatalf("%d pending epochs", n)
	}
	if err := r.ApplyGroupRawEpoch(1, key); err == nil {
		t.Fatal("older epoch displaced a newer one")
	}
	if _, ok := r.pendingEpochs[10+3*maxPendingGroupEpochs-1]; !ok {
		t.Fatal("newest epoch dropped")
	}
}

func TestGroupCreatorCannotAddRosterDevices(t *testing.T) {
	const callID = "1123456789ABCDEF0123456789ABCDEF"
	creator := rosterDevice(0)
	d := NewDirect(t.Context(), nil, nil, nil)
	m := &engineCall{creator: creator}
	service := GroupServiceJID(callID)
	if !d.rosterUpdateAllowed(m, callID, service, rosterUpdate(callID, 1, 0, 1)) {
		t.Fatal("service update refused")
	}
	if d.rosterUpdateAllowed(m, callID, creator, rosterUpdate(callID, 1, 0, 1)) {
		t.Fatal("creator update accepted before any service roster")
	}
	current := rosterUpdate(callID, 1, 0, 1)
	m.groupUpdate = &current
	if !d.rosterUpdateAllowed(m, callID, creator, rosterUpdate(callID, 2, 0)) {
		t.Fatal("creator update with known devices refused")
	}
	if d.rosterUpdateAllowed(m, callID, creator, rosterUpdate(callID, 2, 0, 1, 7)) {
		t.Fatal("creator added a device")
	}
	changed := rosterUpdate(callID, 2, 0, 1)
	changed.Participants[1].Devices[0].PID = 99
	if d.rosterUpdateAllowed(m, callID, creator, changed) {
		t.Fatal("creator changed a PID")
	}
}
