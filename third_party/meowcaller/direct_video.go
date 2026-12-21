package meowcaller

import (
	"context"
	"strconv"
	"sync/atomic"

	"go.mau.fi/whatsmeow/types/events"
)

type directVideo struct {
	preaccept atomic.Bool
	pli       atomic.Bool
}

// AdvertiseVideo must be called before Offer. AnswerAudio is still audio only.
func (d *Direct) AdvertiseVideo() { d.video.preaccept.Store(true) }

func (d *Direct) PlaceVideo(ctx context.Context, target string) error {
	_, err := d.client.CallWithOptions(ctx, target, CallOptions{Video: true})
	return err
}

func (d *Direct) AnswerVideo(ctx context.Context, c *Call) error {
	e := d.client.eng
	e.mu.Lock()
	if m := e.calls[c.id]; m != nil && m.call == c {
		m.remoteVideo = true
	}
	e.mu.Unlock()
	return c.AnswerAudio(ctx)
}

// The receive loop supplies the authenticated SSRC and rate-limits PLIs.
func (d *Direct) RequestVideoKeyframe() { d.video.pli.Store(true) }

// HandleVideo is called on the adapter's video worker, never the whatsmeow
// event dispatcher. whatsmeow already acknowledges UnknownCallEvent.
func (d *Direct) HandleVideo(ev *events.UnknownCallEvent) {
	if ev == nil || ev.Node == nil || ev.Node.Tag != "call" {
		return
	}
	children := ev.Node.GetChildren()
	if len(children) != 1 || children[0].Tag != "video" {
		return
	}
	v := children[0]
	ag := v.AttrGetter()
	id := ag.OptionalString("call-id")
	if _, err := strconv.Atoi(ag.OptionalString("state")); err != nil {
		return
	}
	from := ev.Node.AttrGetter().OptionalJIDOrEmpty("from")
	e := d.client.eng
	e.mu.Lock()
	m := e.calls[id]
	valid := m != nil && !m.group && !from.IsEmpty() && m.from == from
	e.mu.Unlock()
	if valid {
		e.onVideoStanza(&v)
	}
}

// SendVideo writes orientation in every RTP packet, including after a relay
// switch. The matching stanza is sent only when the orientation changes.
func (d *Direct) SetVideoOrientation(c *Call, orientation int) error {
	if err := c.SetVideoOrientation(orientation); err != nil {
		return err
	}
	e := d.client.eng
	e.mu.Lock()
	defer e.mu.Unlock()
	if m := e.calls[c.id]; m != nil && m.videoTx != nil {
		m.videoTx.orientation.Store(uint32(orientation) & 3)
	}
	return nil
}
