package rtccall

import (
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
)

// replace loses the current SFU connection and waits for its replacement,
// which the target is connected to.
func (r *rig) replace() *fakeSFU {
	r.t.Helper()
	old := r.sfu()
	old.lose(livekit.DisconnectReason_UNKNOWN_REASON) // OnReconnecting: the SDK starts its own rejoin
	deadline := time.Now().Add(time.Second)
	for r.sfu() == old {
		if time.Now().After(deadline) {
			r.t.Fatal("did not reconnect")
		}
		time.Sleep(5 * time.Millisecond)
	}
	fresh := r.sfu()
	fresh.set(phone, true)
	return fresh
}

// keepSFU replaces a lost connection with `go sfu.close()` and a new join under
// the same LiveKit identity. sfuConn.close does not stop a join the SDK's own
// recovery worker already has in flight on the old Room (see
// TestSDKDisconnectLeavesJoinInFlight). If that late join reaches the SFU after
// the replacement has joined, the SFU removes the replacement as a duplicate.
// The call takes its identity back instead of ending.
func TestDuplicateAfterReplacementRejoins(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	fresh := r.replace()
	// The old Room's join lands now, with the same identity.
	fresh.lose(livekit.DisconnectReason_DUPLICATE_IDENTITY)
	deadline := time.Now().Add(time.Second)
	for r.sfu() == fresh {
		if time.Now().After(deadline) {
			t.Fatal("did not take the identity back")
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.sfu().set(phone, true)
	stays(t, l, 500*time.Millisecond)
}

// Somebody else keeps taking the identity: give up after maxRetakes.
func TestDuplicateRetakesAreBounded(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	fresh := r.replace()
	for i := range maxRetakes {
		fresh.lose(livekit.DisconnectReason_DUPLICATE_IDENTITY)
		deadline := time.Now().Add(time.Second)
		for r.sfu() == fresh {
			if time.Now().After(deadline) {
				t.Fatalf("retake %d: did not take the identity back", i+1)
			}
			time.Sleep(5 * time.Millisecond)
		}
		fresh = r.sfu()
		fresh.set(phone, true)
	}
	fresh.lose(livekit.DisconnectReason_DUPLICATE_IDENTITY)
	r.ends(l, reasonSFURemoved)
}

// A duplicate long after the last replacement is another client.
func TestDuplicateLongAfterReplacementEnds(t *testing.T) {
	r := newRig(t)
	r.c.t.sfuLateJoin = 100 * time.Millisecond
	l := r.answered()
	fresh := r.replace()
	time.Sleep(300 * time.Millisecond)
	fresh.lose(livekit.DisconnectReason_DUPLICATE_IDENTITY)
	r.ends(l, reasonSFURemoved)
}

// Without a replacement, a duplicate ends the call as before.
func TestDuplicateWithoutReplacementEnds(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	r.sfu().lose(livekit.DisconnectReason_DUPLICATE_IDENTITY)
	r.ends(l, reasonSFURemoved)
}
