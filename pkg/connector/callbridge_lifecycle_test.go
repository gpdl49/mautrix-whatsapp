package connector

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"go.mau.fi/mautrix-whatsapp/pkg/wacall"
)

// A second caller during a bridged call gets a missed-call notice in their
// chat, once per WhatsApp call ID. Nothing is declined.
func TestCallBridgeBusyOfferNotice(t *testing.T) {
	f := testCalls(t, testCallStore(t), "one")
	id := uuid.NewString()
	f.r.busyOffer(wacall.BusyOffer{ID: id, PeerJID: "15550002222@s.whatsapp.net"})
	if body := receiveCall(t, f.notices); !strings.Contains(body, "Missed WhatsApp call") || !strings.Contains(body, "another call") {
		t.Fatal(body)
	}
	f.r.busyOffer(wacall.BusyOffer{ID: id, PeerJID: "15550002222@s.whatsapp.net"})
	f.r.busyOffer(wacall.BusyOffer{ID: uuid.NewString(), PeerJID: "15550002222@s.whatsapp.net", Video: true})
	if body := receiveCall(t, f.notices); !strings.Contains(body, "video") {
		t.Fatal("repeat offer noticed twice, or video notice missing:", body)
	}
	if f.wa.cancelled.Load() != 0 {
		t.Fatal("busy offer declined")
	}
}

// A failed WhatsApp terminate at the end of a call is retried while the
// connection stays up, not only at the next attach.
func TestCallBridgeRetriesFailedHangup(t *testing.T) {
	interval := staleRetryInterval
	staleRetryInterval = 50 * time.Millisecond
	t.Cleanup(func() { staleRetryInterval = interval })
	f := testCalls(t, testCallStore(t), "one")
	f.r.start("peer", f.wa)
	receiveCall(t, f.matrix.waiting)
	close(f.matrix.answer)
	close(f.wa.answer)
	a, b := f.matrix.leg, f.wa.leg
	receiveCall(t, a.read)
	receiveCall(t, b.read)
	b.hangupFails.Store(true)
	close(a.done) // the Matrix user hangs up
	receiveCall(t, f.notices)
	if data := receiveCall(t, f.stale); data != "recovery-wa" {
		t.Fatal(data)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		rows, err := f.r.store.pending(t.Context(), f.r.login)
		mustCall(t, err)
		if len(rows) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("recovery row kept after a successful retry")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
