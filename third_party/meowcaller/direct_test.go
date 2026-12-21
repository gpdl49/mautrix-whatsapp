package meowcaller

import (
	"context"
	"net"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func TestDirectVideoOfferAudioOnly(t *testing.T) {
	wa := whatsmeow.NewClient(&store.Device{LID: creatorJID()}, waLog.Noop)
	var raw *Call
	var sent []waBinary.Node
	d := NewDirect(t.Context(), wa, func(_ context.Context, n waBinary.Node) error {
		sent = append(sent, n)
		return nil
	}, func(c *Call, r Route) bool {
		raw = c
		return r.To == peerJID() && r.Creator == peerJID()
	})
	offer := &events.CallOffer{BasicCallMeta: types.BasicCallMeta{From: peerJID(), CallCreator: peerJID(), CallID: "video"},
		Data: &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "video"}}}}
	d.client.eng.registerIncoming(offer, make([]byte, 32))
	if raw == nil || raw.IsVideo() {
		t.Fatal("expected an audio call")
	}
	if err := raw.AnswerAudio(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 2 {
		t.Fatal("missing preaccept or accept")
	}
	for i, tag := range []string{"preaccept", "accept"} {
		if findChild(&sent[i], tag) == nil || findChild(&sent[i], "video") != nil {
			t.Fatalf("bad %s", tag)
		}
	}
	d.Stop("video", "test")
}

func TestSiblingAndDeviceSignals(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		e, _, _, ended := inboundEngine("one")
		e.c.wa = whatsmeow.NewClient(&store.Device{LID: creatorJID()}, waLog.Noop)
		d := &Direct{client: e.c}
		meta := types.BasicCallMeta{CallID: "one", From: creatorJID()}
		meta.From.Device++
		want := "rejected_elsewhere"
		if accepted {
			want = "accepted_elsewhere"
			d.Handle(&events.CallAccept{BasicCallMeta: meta})
		} else {
			d.Handle(&events.CallReject{BasicCallMeta: meta})
		}
		if len(*ended) != 1 || (*ended)[0] != want {
			t.Fatalf("got %v", *ended)
		}
	}
	for _, reason := range []string{"busy", "decline"} {
		e, _, _, ended := inboundEngine("two")
		d := &Direct{client: e.c}
		m := e.calls["two"]
		m.direction = CallDirectionOutgoing
		sibling := peerJID()
		sibling.Device++
		m.rungDevices = []types.JID{peerJID(), sibling}
		reject := &events.CallReject{BasicCallMeta: types.BasicCallMeta{CallID: "two", From: peerJID()}, Data: &waBinary.Node{Attrs: waBinary.Attrs{"reason": reason}}}
		d.Handle(reject)
		want := "rejected"
		if reason == "busy" {
			if len(*ended) != 0 {
				t.Fatal("other device still ringing")
			}
			reject.From = sibling
			d.Handle(reject)
			want = "busy"
		}
		if len(*ended) != 1 || (*ended)[0] != want {
			t.Fatalf("got %v", *ended)
		}
	}
}

func TestMediaPanicStopsEngine(t *testing.T) {
	e, _, _, ended := inboundEngine("panic")
	func() { defer e.recoverMedia("panic"); panic("fake codec panic") }()
	if len(*ended) != 1 || (*ended)[0] != "media_panic" || e.lookup("panic") != nil {
		t.Fatal(*ended)
	}
}

// No packets leave loopback. Hold the UDP listener silent through cancellation.
func TestSilentRelayDialCancellation(t *testing.T) {
	sock, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	e, _, _, _ := inboundEngine("silent")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := e.dialRelay(ctx, sock.LocalAddr().(*net.UDPAddr)); done <- err }()
	_ = sock.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err = sock.ReadFrom(make([]byte, 1500)); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err = <-done:
		if err == nil {
			t.Fatal("unexpected handshake")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("dial leaked")
	}
}
