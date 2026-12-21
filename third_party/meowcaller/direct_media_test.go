package meowcaller

import (
	"bytes"
	"context"
	"io"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller/relay"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

type loopRelay struct {
	send, recv chan []byte
	closed     chan struct{}
}

func (r loopRelay) Send(p []byte) (int, error) {
	if relay.ClassifyRelayPacket(p) == relay.RelayPacketRtp {
		select {
		case r.send <- bytes.Clone(p):
		case <-r.closed:
			return 0, io.EOF
		}
	}
	return len(p), nil
}
func (r loopRelay) Recv(p []byte) (int, error) {
	select {
	case pkt := <-r.recv:
		return copy(p, pkt), nil
	case <-r.closed:
		return 0, io.EOF
	}
}
func (r loopRelay) Close() error         { close(r.closed); return nil }
func (loopRelay) BufferedAmount() uint64 { return 0 }

type tone struct{}

func (tone) ReadFrame() ([]float32, error) {
	f := make([]float32, FrameSamples)
	for i := range f {
		f[i] = float32(0.4 * math.Sin(float64(i)*math.Pi/16))
	}
	return f, nil
}
func (tone) Close() error { return nil }

// Two devices in one process, identical call ID, opposite participants.
// Exercise the actual MLow, RTP, playout and worker lifetimes on a fake wire.
func TestDirectMediaPair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := "0123456789ABCDEF0123456789ABCDEF"
		a, b := make(chan []byte, 5), make(chan []byte, 5)
		start := func(self, peer types.JID, wire loopRelay, inbound bool) (*Direct, *atomic.Int32) {
			d := NewDirect(t.Context(), nil, func(context.Context, waBinary.Node) error { return nil }, nil)
			e := d.client.eng
			e.dial = func(context.Context, *net.UDPAddr) (relayChannel, error) { return wire, nil }
			c := &Call{eng: e, id: id, peer: peer}
			audible := new(atomic.Int32)
			c.Receive(SinkFunc(func(f []float32) {
				if rmsFloat32(f) > 0.001 {
					audible.Add(1)
				}
			}))
			c.Play(tone{})
			rd := ownOffer()
			rd.relayTokens = [][]byte{{1}, {2}, {3}}
			rd.relayKeyASCII = []byte("synthetic")
			m := &engineCall{call: c, callKey: iota32(), relay: rd, selfLID: self.String(), peerLID: peer.String(), direction: CallDirectionOutgoing}
			if inbound {
				m.direction = CallDirectionIncoming
				m.acceptSent = true
			}
			e.calls[id] = m
			e.maybeStartMedia(id)
			return d, audible
		}
		first, n1 := start(creatorJID(), peerJID(), loopRelay{a, b, make(chan struct{})}, false)
		second, n2 := start(peerJID(), creatorJID(), loopRelay{b, a, make(chan struct{})}, true)
		defer first.Stop(id, "test")
		defer second.Stop(id, "test")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if n1.Load() < 10 || n2.Load() < 10 {
			t.Fatalf("audible frames %d/%d, sent %d/%d, decoded %d/%d", n1.Load(), n2.Load(), first.Stats.AudioOut.Load(), second.Stats.AudioOut.Load(), first.Stats.AudioIn.Load(), second.Stats.AudioIn.Load())
		}
		first.Stop(id, "test")
		synctest.Wait()
		if second.client.eng.lookup(id) == nil {
			t.Fatal("one engine ended the other")
		}
		second.Stop(id, "test")
	})
}
