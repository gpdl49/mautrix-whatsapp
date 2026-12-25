//lint:file-ignore SA1019 Call signalling is only reachable through DangerousInternals.

package wacall

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"time"

	mc "github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
)

const ackTimeout = 10 * time.Second

// whatsmeow 64f1e9c removes the waiter under lock, then delivers outside
// the lock. CancelResponse deletes by ID and closes its channel argument.
// Pass a disposable channel so cancellation cannot close a channel under a
// concurrent sender. WaitResponse is buffered, so late delivery never blocks.
func (l *client) waiter(id string) (<-chan *waBinary.Node, func()) {
	di := l.wa.DangerousInternals()
	return di.WaitResponse(id), func() { di.CancelResponse(id, make(chan *waBinary.Node)) }
}

func (c *call) send(ctx context.Context, node waBinary.Node) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	defer context.AfterFunc(c.ctx, cancel)()
	if c.ctx.Err() != nil {
		return context.Canceled
	}
	action := node.GetChildren()[0].Tag
	if action != "offer" && action != "preaccept" && action != "accept" && action != "relaylatency" {
		return c.login.send(ctx, node)
	}
	ch, remove := c.login.waiter(node.AttrGetter().String("id"))
	// Start before sending so errors, panics and instantaneous replies
	// cannot leave a registration behind.
	go func() {
		defer remove()
		defer func() {
			if v := recover(); v != nil {
				c.login.logPanic("ack", v)
				_ = c.end(context.Background(), "ack_panic", true)
			}
		}()
		timer := time.NewTimer(ackTimeout)
		defer timer.Stop()
		select {
		case <-c.ctx.Done():
		case <-timer.C:
			if action == "offer" {
				_ = c.end(context.Background(), "offer_timeout", true)
			}
		case ack := <-ch:
			if c.ctx.Err() != nil {
				return
			}
			if !isAck(ack) {
				// The socket dropped before the ack. An unsent offer cannot
				// be recovered; anything else waits out the reconnect grace.
				if action == "offer" {
					c.login.socketDown(false)
					c.disconnected()
				}
				return
			}
			code := ackError(ack)
			if code == ackPartial && c.group != nil {
				code = 0
			}
			if code != 0 {
				c.ackCode.Store(code)
				if action == "offer" || action == "accept" {
					_ = c.end(context.Background(), "server_error", action == "accept")
				}
				return
			}
			c.direct.Handle(ack)
		}
	}()
	return c.login.send(ctx, node)
}

func isAck(n *waBinary.Node) bool {
	return n != nil && n.Tag == "ack" && n.AttrGetter().OptionalString("class") == "call"
}
func ackError(n *waBinary.Node) int64 {
	raw := n.AttrGetter().OptionalString("error")
	if raw == "" {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 16)
	if err != nil {
		return -1
	}
	return int64(v)
}

func (l *client) terminal(r mc.Route, reject bool) waBinary.Node {
	var n waBinary.Node
	if reject {
		n = signaling.BuildReject(r.ID, r.To, r.Creator)
	} else {
		n = signaling.BuildTerminate(&signaling.TerminateParams{CallID: r.ID, To: r.To, CallCreator: r.Creator, TargetDevices: r.Devices})
	}
	n.Attrs["id"] = l.wa.GenerateMessageID()
	return n
}

func (l *client) EndStale(ctx context.Context, data []byte) (err error) {
	if onlyRangData(data) {
		return nil
	}
	var r mc.Route
	if json.Unmarshal(data, &r) != nil || r.ID == "" || !routable(r) || !directJID(r.Creator) {
		return errors.New("wacall: invalid recovery data")
	}
	for _, dev := range r.Devices {
		if !directJID(dev) {
			return errors.New("wacall: invalid target device")
		}
	}
	status := "send_failed"
	var code int64
	defer func() {
		if recover() != nil {
			status = "panic"
			err = errPanic
		}
		l.log.Info().Str("call_ref", callRef(r.ID)).Str("status", status).Int64("ack_error", code).Msg("WhatsApp stale call terminate")
	}()
	ctx, cancel := context.WithTimeout(ctx, ackTimeout)
	defer cancel()
	defer context.AfterFunc(l.lifetime, cancel)()
	if l.lifetime.Err() != nil {
		status = "closed"
		return io.ErrClosedPipe
	}
	n := l.terminal(r, false)
	ch, remove := l.waiter(n.AttrGetter().String("id"))
	defer remove()
	if err = l.send(ctx, n); err != nil {
		return errors.New("wacall: stale terminate failed")
	}
	select {
	case <-ctx.Done():
		status = "timeout"
		return ctx.Err()
	case ack := <-ch:
		if !isAck(ack) {
			status = "disconnected"
			return errors.New("wacall: disconnected during recovery")
		}
		code = ackError(ack)
		switch code {
		case 0:
			status = "ack"
		case 404, 410:
			status = "gone"
		default:
			status = "rejected"
			return errors.New("wacall: server rejected stale terminate")
		}
		return nil
	}
}
