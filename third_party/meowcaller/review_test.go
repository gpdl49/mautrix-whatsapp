package meowcaller

// Review tests. Each one documents a finding; see the review report.

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"strconv"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// A <transport> (or <relaylatency>) stanza is sent by the call peer. Direct
// forwards it to onRelay, which replaces the relay the server put in the offer
// with whatever <relay> the peer nested in it, and media then dials that address.
func TestReviewPeerTransportReplacesRelay(t *testing.T) {
	id := "0123456789ABCDEF0123456789ABCDEF"
	peer := peerJID()
	d := NewDirect(t.Context(), nil, func(context.Context, waBinary.Node) error { return nil }, nil)
	e := d.client.eng
	dialed := make(chan *net.UDPAddr, 1)
	e.dial = func(_ context.Context, addr *net.UDPAddr) (relayChannel, error) {
		dialed <- addr
		return nil, fmt.Errorf("stop here")
	}
	c := &Call{eng: e, id: id, peer: peer, phase: CallPhaseRinging}
	rd := ownOffer() // what the server's offer carried
	rd.relayTokens = [][]byte{{1}, {2}, {3}}
	rd.relayKeyASCII = []byte("synthetic")
	e.calls[id] = &engineCall{call: c, callKey: iota32(), relay: rd, selfLID: creatorJID().String(),
		peerLID: peer.String(), creator: peer, from: peer, direction: CallDirectionIncoming}

	hostile := &waBinary.Node{Tag: "transport", Attrs: waBinary.Attrs{"call-id": id, "call-creator": peer},
		Content: []waBinary.Node{{Tag: "relay", Content: []waBinary.Node{
			{Tag: "token", Attrs: waBinary.Attrs{"id": "0"}, Content: []byte("t")},
			{Tag: "key", Content: []byte("k")},
			{Tag: "te2", Attrs: waBinary.Attrs{"relay_name": "evil", "token_id": "0", "is_fna": "1"},
				Content: []byte{10, 96, 0, 1, 0x00, 0x35}}, // 10.96.0.1:53
		}}}}
	d.Handle(&events.CallTransport{BasicCallMeta: types.BasicCallMeta{CallID: id, From: peer, CallCreator: peer}, Data: hostile})

	e.mu.Lock()
	e.calls[id].acceptSent = true // the bridge user answers
	e.mu.Unlock()
	e.maybeStartMedia(id)
	select {
	case addr := <-dialed:
		if addr.String() == "10.96.0.1:53" {
			t.Logf("FINDING: media dialed the peer-supplied relay %s instead of the offer's", addr)
			return
		}
		t.Fatalf("dialed %s", addr)
	case <-time.After(2 * time.Second):
		t.Fatal("no dial")
	}
}

// Memory one roster entry costs: every connected device with a PID gets three
// SRTP pipelines, an SRTCP receiver and an MLow decoder as soon as the roster is
// applied, whether or not it ever sends audio. Nothing caps the roster size.
func TestReviewRosterMemoryPerDevice(t *testing.T) {
	const n = 1000
	// 9 SSRCs per device share one 32-bit space; this call ID has no collision at n=1000.
	callID := "1123456789ABCDEF0123456789ABCDEF"
	first := types.JID{User: "300000000000000", Server: types.HiddenUserServer, Device: 1}
	r, err := newParticipantReceiveRegistry(callID, iota32(), creatorJID().String(), first.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	update := groupCallUpdate{CallID: callID, TransactionID: 1}
	for i := 0; i < n; i++ {
		j := types.JID{User: "4" + strconv.Itoa(100000000+i), Server: types.HiddenUserServer, Device: 1}
		update.Participants = append(update.Participants, groupCallParticipant{JID: j.ToNonAD(), State: "connected",
			Devices: []groupCallDevice{{JID: j, PID: uint32(i + 2), HasPID: true}}})
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	if err = r.ApplyGroupUpdate(update); err != nil {
		t.Fatal(err)
	}
	took := time.Since(start)
	runtime.GC()
	runtime.ReadMemStats(&after)
	per := (after.HeapAlloc - before.HeapAlloc) / n
	t.Logf("FINDING: %d-device roster accepted in %v; %d bytes retained per device (%d MiB total)",
		n, took, per, (after.HeapAlloc-before.HeapAlloc)>>20)
	runtime.KeepAlive(r)
}
