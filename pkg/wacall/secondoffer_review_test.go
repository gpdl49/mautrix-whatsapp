package wacall

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// Review: a second 1:1 offer while a call is active reaches nobody. The
// connector's "Missed WhatsApp call (busy)" path (callbridge.go reserve) can
// never run for it, and nothing is sent to WhatsApp.
func TestReviewSecondOfferWhileBusyIsDropped(t *testing.T) {
	l := login(t)
	defer l.Close()
	var rang, sent atomic.Int32
	l.OnIncoming(func(callmedia.IncomingCall) { rang.Add(1) })
	l.send = func(context.Context, waBinary.Node) error { sent.Add(1); return nil }
	bind(t, l, true) // a call is ringing or live
	before := sent.Load()
	from := types.NewJID("15550002222", types.DefaultUserServer)
	l.handle(&events.CallOffer{
		BasicCallMeta: types.BasicCallMeta{From: from, CallCreator: from, CallID: "second", Timestamp: time.Now()},
		Data:          &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"call-id": "second", "call-creator": from.String()}},
	})
	time.Sleep(50 * time.Millisecond)
	if rang.Load() != 0 || sent.Load() != before {
		t.Fatalf("expected the documented silent drop, rang=%d sent=%d", rang.Load(), sent.Load()-before)
	}
	t.Log("second offer: handler not called, nothing sent to WhatsApp (no busy decline, no notice)")
}
