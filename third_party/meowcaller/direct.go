// Local bridge adapter. Keep independent from the raw handler installation in NewClient.
package meowcaller

import (
	"context"
	"sync/atomic"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// Direct owns exactly one call. The caller supplies typed events and
// correlated acknowledgements. No hooks are installed on the login.
type Direct struct {
	video  directVideo
	client *Client
	ctx    context.Context
	attach func(*Call, Route) bool
	Stats  PacketStats
	group  directGroup

	panicLog zerolog.Logger // homestacks: media panic reporting
}

// Route holds only the addressing needed for a later terminate.
type Route struct {
	ID          string
	To, Creator types.JID
	Devices     []types.JID
}

type PacketStats struct {
	RelayIn, RTPIn, AudioIn, AudioOut, DecodeFailures, SendFailures atomic.Uint64
	RelaySelected, Allocated, Reported                              atomic.Bool
	FirstAudio                                                      atomic.Int64
	EpochsMissed                                                    atomic.Uint64 // Group devices we could not give our key to.
	RTCPIn                                                          atomic.Uint64 // homestacks: authenticated peer RTCP, for the inactivity timeout
}

func NewDirect(ctx context.Context, wa *whatsmeow.Client, send func(context.Context, waBinary.Node) error, attach func(*Call, Route) bool) *Direct {
	c := &Client{wa: wa, log: zerolog.Nop(), offerGate: func(o IncomingOffer) bool { return !o.Group }}
	c.eng = newEngine(c)
	d := &Direct{ctx: ctx, client: c, attach: attach, panicLog: zerolog.Nop()}
	c.eng.direct = d
	c.eng.sendCallNode = send
	return d
}

func (d *Direct) Place(ctx context.Context, target string) error {
	_, err := d.client.Call(ctx, target)
	return err
}

func (d *Direct) Offer(ev *events.CallOffer) { d.client.eng.onOffer(ev) }

func (d *Direct) Stop(id, reason string) { d.client.eng.finishCall(id, reason) }

// Handle only forwards direct call events. Leave unknown and video controls to
// whatsmeow, including the normal ack and event dispatch.
func (d *Direct) Handle(event any) {
	if d.handleGroup(event) {
		return
	}
	e := d.client.eng
	switch ev := event.(type) {
	case *events.CallOffer:
		e.finishRingingCallOnEndedNotice(ev)
	case *events.CallPreAccept:
		e.onPreAccept(ev)
	case *events.CallAccept:
		if e.endElsewhere(ev.BasicCallMeta, terminateReasonAcceptedElsewhere) {
			return
		}
		e.onAccept(ev)
	case *events.CallRelayLatency:
		e.onRelay(ev.CallID, ev.Data)
		e.onRelayLatency(ev)
	case *events.CallTransport:
		e.onRelay(ev.CallID, ev.Data)
	case *events.CallTerminate:
		e.onTerminate(ev.CallID, ev.Reason)
	case *events.CallReject:
		reason := ""
		if ev.Data != nil {
			reason = ev.Data.AttrGetter().OptionalString("reason")
		}
		if reason == rejectReasonBusy || reason == rejectReasonEnc {
			e.rejectDevice(ev, reason)
		} else if !e.endElsewhere(ev.BasicCallMeta, terminateReasonRejectedElsewhere) {
			e.onReject(ev)
		}
	case *waBinary.Node:
		e.onCallAck(ev)
	}
}

func (e *engine) endElsewhere(meta types.BasicCallMeta, reason string) bool {
	e.mu.Lock()
	m := e.calls[meta.CallID]
	ringing := m != nil && m.direction == CallDirectionIncoming && !m.acceptSent
	e.mu.Unlock()
	if ringing && !meta.From.IsEmpty() && (meta.From.ToNonAD() == e.c.wa.Store.GetLID().ToNonAD() || meta.From.ToNonAD() == e.c.wa.Store.GetJID().ToNonAD()) {
		e.finishCall(meta.CallID, reason)
		return true
	}
	return false
}

// A busy or undecryptable device does not speak for its siblings.
func (e *engine) rejectDevice(ev *events.CallReject, reason string) {
	e.mu.Lock()
	m := e.calls[ev.CallID]
	last := false
	if m != nil && m.direction == CallDirectionOutgoing {
		for i, dev := range m.rungDevices {
			if dev == ev.From {
				m.rungDevices = append(m.rungDevices[:i:i], m.rungDevices[i+1:]...)
				last = len(m.rungDevices) == 0
				break
			}
		}
	}
	e.mu.Unlock()
	if last {
		e.finishCall(ev.CallID, reason)
	}
}

func (e *engine) recoverMedia(id string) {
	if v := recover(); v != nil {
		e.reportMediaPanic(v) // homestacks: media panic reporting
		e.finishCall(id, "media_panic")
	}
}
