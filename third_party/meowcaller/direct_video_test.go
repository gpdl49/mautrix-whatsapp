package meowcaller

import (
	"bytes"
	"context"
	"io"
	"net"
	"os/exec"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/signaling"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func TestDirectVideoSignalling(t *testing.T) {
	wa := whatsmeow.NewClient(&store.Device{LID: creatorJID()}, waLog.Noop)
	var sent []waBinary.Node
	var raw *Call
	d := NewDirect(t.Context(), wa, func(_ context.Context, n waBinary.Node) error { sent = append(sent, n); return nil }, func(c *Call, _ Route) bool { raw = c; return true })
	d.AdvertiseVideo()
	offer := &events.CallOffer{BasicCallMeta: types.BasicCallMeta{From: peerJID(), CallCreator: peerJID(), CallID: "video"}, Data: &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "video"}}}}
	d.client.eng.registerIncoming(offer, make([]byte, 32))
	defer d.Stop("video", "test")
	if err := d.AnswerVideo(t.Context(), raw); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 2 || !raw.IsReceivingVideo() || raw.IsSendingVideo() {
		t.Fatal("expected receive-only")
	}
	for _, node := range sent {
		if findChild(&node, "video") == nil {
			t.Fatal("missing decoder")
		}
	}
	state := func(n int, from types.JID) {
		node := signaling.BuildVideoState("video", creatorJID(), peerJID(), "wrap", n, 2, "")
		node.Attrs["from"] = from
		d.HandleVideo(&events.UnknownCallEvent{Node: &node})
	}
	state(0, creatorJID())
	if !raw.IsReceivingVideo() {
		t.Fatal("wrong peer")
	}
	state(0, peerJID())
	if raw.IsReceivingVideo() {
		t.Fatal("still receiving")
	}
	if err := raw.StartVideo(); err != nil {
		t.Fatal(err)
	}
	state(4, peerJID())
	if !raw.IsSendingVideo() {
		t.Fatal("not upgraded")
	}
	if err := raw.StopVideo(); err != nil {
		t.Fatal(err)
	}
	state(4, peerJID())
	if raw.IsSendingVideo() {
		t.Fatal("late acceptance re-enabled camera")
	}
	state(11, peerJID())
	if err := raw.AcceptVideo(); err != nil {
		t.Fatal(err)
	}
	state(1, peerJID())
	if !raw.IsReceivingVideo() || raw.IsSendingVideo() {
		t.Fatal("peer upgrade enabled local camera")
	}
}

type videoWire struct{ loopRelay }

func (w videoWire) Send(p []byte) (int, error) {
	if relay.ClassifyRelayPacket(p) == relay.RelayPacketRtcp {
		select {
		case w.send <- bytes.Clone(p):
			return len(p), nil
		case <-w.closed:
			return 0, io.EOF
		}
	}
	return w.loopRelay.Send(p)
}

type videoReceiver struct {
	frames      chan []byte
	orientation atomic.Int32
}

func (s *videoReceiver) Close() error { return nil }

func (s *videoReceiver) SetOrientation(i int) { s.orientation.Store(int32(i)) }

func (s *videoReceiver) WriteVideo(data []byte) error { s.frames <- bytes.Clone(data); return nil }

func TestDirectVideoRelay(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	sample, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=320x240", "-frames:v", "1", "-c:v", "libx264", "-f", "h264", "-").Output()
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		id := "0123456789ABCDEF0123456789ABCDEF"
		a, b := make(chan []byte, 128), make(chan []byte, 128)
		var requested atomic.Int32
		start := func(self, peer types.JID, wire loopRelay, incoming bool) (*Direct, *Call, *videoReceiver) {
			d := NewDirect(t.Context(), nil, func(context.Context, waBinary.Node) error { return nil }, nil)
			e := d.client.eng
			e.dial = func(context.Context, *net.UDPAddr) (relayChannel, error) { return videoWire{wire}, nil }
			c := &Call{eng: e, id: id, peer: peer}
			sink := &videoReceiver{frames: make(chan []byte, 2)}
			c.ReceiveVideo(sink)
			c.OnVideoKeyframeRequest(func() { requested.Add(1) })
			c.Play(tone{})
			c.Receive(SinkFunc(func([]float32) {}))
			rd := ownOffer()
			rd.relayTokens = [][]byte{{1}, {2}, {3}}
			rd.relayKeyASCII = []byte("synthetic")
			m := &engineCall{call: c, callKey: iota32(), relay: rd, selfLID: self.String(), peerLID: peer.String(), from: peer, creator: creatorJID(), direction: CallDirectionOutgoing, localVideo: true, remoteVideo: true}
			if incoming {
				m.direction = CallDirectionIncoming
				m.acceptSent = true
			}
			e.calls[id] = m
			e.maybeStartMedia(id)
			return d, c, sink
		}
		d1, c1, s1 := start(creatorJID(), peerJID(), loopRelay{a, b, make(chan struct{})}, false)
		d2, c2, s2 := start(peerJID(), creatorJID(), loopRelay{b, a, make(chan struct{})}, true)
		defer d1.Stop(id, "test")
		defer d2.Stop(id, "test")
		time.Sleep(time.Second)
		for _, d := range []*Direct{d1, d2} {
			d.RequestVideoKeyframe()
		}
		for _, c := range []*Call{c1, c2} {
			if err := c.eng.direct.SetVideoOrientation(c, 3); err != nil {
				t.Fatal(err)
			}
			if err := c.SendVideo(sample); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
		synctest.Wait()
		for _, s := range []*videoReceiver{s1, s2} {
			select {
			case got := <-s.frames:
				if !bytes.Equal(bytes.Join(rtp.SplitAnnexB(got), nil), bytes.Join(rtp.SplitAnnexB(sample), nil)) || s.orientation.Load() != 3 {
					t.Fatal("changed picture or orientation")
				}
			default:
				t.Fatal("missing picture")
			}
		}
		if requested.Load() < 2 || d1.Stats.AudioIn.Load() == 0 || d2.Stats.AudioIn.Load() == 0 {
			t.Fatal("missing PLI or audio", requested.Load())
		}
	})
}

func TestDirectVideoAudioOnlyAnswer(t *testing.T) {
	wa := whatsmeow.NewClient(&store.Device{LID: creatorJID()}, waLog.Noop)
	d := NewDirect(t.Context(), wa, func(context.Context, waBinary.Node) error { return nil }, nil)
	e := d.client.eng
	c := &Call{eng: e, id: "out", peer: peerJID(), phase: CallPhaseCalling}
	e.calls[c.id] = &engineCall{call: c, direction: CallDirectionOutgoing, localVideo: true, remoteVideo: true, from: peerJID(), peerLID: peerJID().String()}
	defer d.Stop(c.id, "test")
	d.Handle(&events.CallAccept{BasicCallMeta: types.BasicCallMeta{From: peerJID(), CallID: c.id}, Data: &waBinary.Node{Tag: "accept"}})
	if c.IsVideo() {
		t.Fatal("audio-only accept left camera negotiated")
	}
}
