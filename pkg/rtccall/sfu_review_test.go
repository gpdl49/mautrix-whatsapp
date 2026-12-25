package rtccall

import (
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
)

// keepSFU replaces a lost connection with `go sfu.close()` and a new join under
// the same LiveKit identity. sfuConn.close does not stop a join the SDK's own
// recovery worker already has in flight on the old Room (it runs on the call's
// context, see connectSFU). If that late join reaches the SFU after the
// replacement has joined, the SFU removes the replacement as a duplicate, and
// this is what the call does with it: it ends, though nothing is wrong.
func TestReviewDuplicateAfterReplacementEndsCall(t *testing.T) {
	r := newRig(t)
	l := r.answered()
	old := r.sfu()
	old.lose(livekit.DisconnectReason_UNKNOWN_REASON) // OnReconnecting: the SDK starts its own rejoin
	deadline := time.Now().Add(time.Second)
	for r.sfu() == old {
		if time.Now().After(deadline) {
			t.Fatal("did not reconnect")
		}
		time.Sleep(5 * time.Millisecond)
	}
	fresh := r.sfu()
	fresh.set(phone, true)
	// The old Room's join lands now, with the same identity.
	fresh.lose(livekit.DisconnectReason_DUPLICATE_IDENTITY)
	select {
	case <-l.Done():
		t.Fatalf("the call ended with %q instead of reconnecting once more", l.EndReason())
	case <-time.After(500 * time.Millisecond):
	}
}
