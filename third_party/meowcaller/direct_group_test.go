package meowcaller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/signaling"
	"github.com/purpshell/meowcaller/stun"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// fakeCall is WhatsApp's side of one group call: the service that keeps the
// roster and the relay that forwards media. It copies what live calls showed:
// updates come from <call-id>@call, name a PID only when it changed, and number
// the relay separately from the roster; the relay forwards someone's packets
// only to those whose allocate subscribes to them.
type fakeCall struct {
	t  *testing.T
	mu sync.Mutex

	id      string
	group   types.JID
	creator types.JID
	members []*member
	tx      uint32
	relayTx uint32
	relayIP byte
	epochs  map[uint32]int // enc_rekey stanzas by transaction
	rogue   func(to *member)
}

type member struct {
	*Direct
	call    *Call
	jid     types.JID
	pid     int
	in      bool
	told    map[*member]bool // whose PIDs the service has given this member
	hz      float64
	ended   string
	port    *groupPort
	heard   []float32
	answers []string // tags of what this member sent
}

type groupPort struct {
	f      *fakeCall
	m      *member
	addr   string
	subs   []uint32
	recv   chan []byte
	closed chan struct{}
	once   sync.Once
}

func (p *groupPort) BufferedAmount() uint64 { return 0 }
func (p *groupPort) Close() error           { p.once.Do(func() { close(p.closed) }); return nil }
func (p *groupPort) Recv(buf []byte) (int, error) {
	select {
	case pkt := <-p.recv:
		return copy(buf, pkt), nil
	case <-p.closed:
		return 0, io.EOF
	}
}
func (p *groupPort) Send(pkt []byte) (int, error) {
	select {
	case <-p.closed:
		return 0, io.EOF
	default:
	}
	p.f.mu.Lock()
	defer p.f.mu.Unlock()
	switch relay.ClassifyRelayPacket(pkt) {
	case relay.RelayPacketStun:
		if mt, _ := stun.StunMessageType(pkt); mt == stun.MsgAllocateRequest {
			p.subs = nil
			for _, attr := range stun.ParseStunAttributes(pkt) {
				for v := attr.Value; attr.AttrType == 0x4021 && len(v) >= 4; v = v[4:] {
					p.subs = append(p.subs, uint32(v[3]))
				}
			}
		}
	case relay.RelayPacketRtp, relay.RelayPacketRtcp:
		for _, m := range p.f.members {
			q := m.port
			if m == p.m || !p.m.in || q == nil || q.addr != p.addr || !slices.Contains(q.subs, uint32(p.m.pid)) {
				continue
			}
			select {
			case q.recv <- bytes.Clone(pkt):
			default:
			}
		}
	}
	return len(pkt), nil
}

type sine struct {
	hz float64
	n  *int
}

func (s sine) ReadFrame() ([]float32, error) {
	f := make([]float32, FrameSamples)
	for i := range f {
		f[i] = float32(0.3 * math.Sin(2*math.Pi*s.hz*float64(*s.n)/SampleRate))
		*s.n++
	}
	return f, nil
}
func (sine) Close() error { return nil }

func (f *fakeCall) join(user string, hz float64) *member {
	m := &member{jid: types.JID{User: user, Server: types.HiddenUserServer, Device: 3}, pid: len(f.members), hz: hz, told: map[*member]bool{}}
	wa := whatsmeow.NewClient(&store.Device{LID: m.jid}, waLog.Noop)
	m.Direct = NewDirect(f.t.Context(), wa, func(_ context.Context, n waBinary.Node) error { return f.fromMember(m, n) },
		func(c *Call, r Route) bool {
			if r.To != GroupServiceJID(c.id) || r.ID != c.id || r.Creator.IsEmpty() {
				f.t.Errorf("bad route %+v", r)
			}
			m.call = c
			c.Play(sine{hz, new(int)})
			c.Receive(SinkFunc(func(pcm []float32) { f.mu.Lock(); m.heard = append(m.heard, pcm...); f.mu.Unlock() }))
			c.OnEnd(func(reason string) { f.mu.Lock(); m.ended = reason; f.mu.Unlock() })
			return true
		})
	m.group.seal = func(_ context.Context, _ types.JID, key []byte) (sealedEpoch, error) {
		return sealedEpoch{ciphertext: bytes.Clone(key), encType: "pkmsg", identity: []byte("identity")}, nil
	}
	m.group.open = func(_ context.Context, e *signaling.CallControlEnvelope) ([]byte, error) {
		enc := e.Action.GetChildByTag("enc")
		return bytes.Clone(enc.Content.([]byte)), nil
	}
	m.client.eng.dial = func(_ context.Context, addr *net.UDPAddr) (relayChannel, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		m.port = &groupPort{f: f, m: m, addr: addr.String(), recv: make(chan []byte, 64), closed: make(chan struct{})}
		return m.port, nil
	}
	f.members = append(f.members, m)
	return m
}

// fromMember is the service receiving a stanza. Like the network, it reacts later.
func (f *fakeCall) fromMember(m *member, n waBinary.Node) error {
	action := n.GetChildren()[0]
	f.mu.Lock()
	defer f.mu.Unlock()
	m.answers = append(m.answers, action.Tag)
	switch action.Tag {
	case "offer":
		f.id = action.AttrGetter().String("call-id")
		m.in = true
		f.tx, f.relayTx = 10, 1
	case "accept":
		m.in = true
	case "enc_rekey":
		tx, _ := strconv.Atoi(action.AttrGetter().String("transaction-id"))
		f.epochs[uint32(tx)]++
		if _, ok := action.GetOptionalChildByTag("device-identity"); !ok {
			f.t.Error("pkmsg epoch without a device identity")
		}
		for _, to := range f.members {
			if to.jid == n.Attrs["to"] {
				go to.Handle(control(m.jid, action))
			}
		}
	}
	return nil
}

func (f *fakeCall) leave(m *member) { f.mu.Lock(); m.in = false; f.mu.Unlock() }

func control(from types.JID, action waBinary.Node) *events.UnknownCallEvent {
	return &events.UnknownCallEvent{Node: &waBinary.Node{
		Tag: "call", Attrs: waBinary.Attrs{"from": from, "id": "x", "t": "1"}, Content: []waBinary.Node{action},
	}}
}

func (f *fakeCall) roster(to *member, attrs waBinary.Attrs) waBinary.Node {
	info := waBinary.Node{Tag: "group_info", Attrs: waBinary.Attrs{"media": "audio", "group-jid": f.group}}
	for k, v := range attrs {
		info.Attrs[k] = v
	}
	var users []waBinary.Node
	for _, m := range f.members {
		dev := waBinary.Node{Tag: "device", Attrs: waBinary.Attrs{"jid": m.jid}}
		user := waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": m.jid.ToNonAD(), "state": "invited"}}
		if m.in {
			user.Attrs["state"] = "connected"
			if !to.told[m] {
				dev.Attrs["pid"] = strconv.Itoa(m.pid)
				to.told[m] = true
			}
		}
		user.Content = []waBinary.Node{dev}
		users = append(users, user)
	}
	info.Content = users
	return info
}

func (f *fakeCall) relayNode() waBinary.Node {
	return waBinary.Node{Tag: "relay", Attrs: waBinary.Attrs{
		"uuid": "u", "participant_uuid": "p", "transaction-id": strconv.Itoa(int(f.relayTx)),
	}, Content: []waBinary.Node{
		{Tag: "token", Attrs: waBinary.Attrs{"id": "0"}, Content: []byte("token")},
		{Tag: "key", Content: []byte("synthetic")},
		{Tag: "te2", Attrs: waBinary.Attrs{"relay_name": fmt.Sprintf("test%d", f.relayIP), "token_id": "0"},
			Content: []byte{192, 0, 2, f.relayIP, 0x0d, 0x96}},
	}}
}

func update(id string, creator types.JID, children ...waBinary.Node) waBinary.Node {
	return waBinary.Node{Tag: "group_update", Attrs: waBinary.Attrs{"call-id": id, "call-creator": creator}, Content: children}
}

// announce sends everyone in the call a new roster, and asks one of them for a
// new epoch.
func (f *fakeCall) announce(rekey *member) {
	f.mu.Lock()
	f.tx++
	stanzas := make(map[*member]*events.UnknownCallEvent)
	for _, m := range f.members {
		if !m.in {
			continue
		}
		attrs := waBinary.Attrs{"transaction-id": strconv.Itoa(int(f.tx)), "connected-limit": "32"}
		if m == rekey {
			attrs["rekey"] = "1"
		}
		stanzas[m] = control(GroupServiceJID(f.id), update(f.id, f.creator, f.roster(m, attrs)))
	}
	f.mu.Unlock()
	for m, stanza := range stanzas {
		m.Handle(stanza)
	}
	synctest.Wait()
	for m, stanza := range stanzas {
		m.Handle(stanza) // A resent stanza must not make a second epoch.
	}
}

// allocate sends the relay to these members, numbered below the current roster.
func (f *fakeCall) allocate(to ...*member) {
	f.mu.Lock()
	info := waBinary.Node{Tag: "group_info", Attrs: waBinary.Attrs{"media": "audio",
		"transaction-id": strconv.Itoa(int(f.tx - 1)), "connected-limit": "32"}}
	node := control(GroupServiceJID(f.id), update(f.id, f.creator, info, f.relayNode()))
	f.mu.Unlock()
	for _, m := range to {
		m.Handle(node)
	}
}

func (f *fakeCall) invite(m *member) {
	f.t.Helper()
	info := waBinary.Node{Tag: "group_info", Attrs: waBinary.Attrs{"media": "audio", "transaction-id": "1", "connected-limit": "32", "rekey": "1"}}
	f.mu.Lock()
	info.Content = []waBinary.Node{
		{Tag: "user", Attrs: waBinary.Attrs{"jid": f.creator.ToNonAD(), "state": "connected"},
			Content: []waBinary.Node{{Tag: "device", Attrs: waBinary.Attrs{"jid": f.creator, "pid": "0"}}}},
		{Tag: "user", Attrs: waBinary.Attrs{"jid": m.jid.ToNonAD(), "state": "invited"}},
	}
	id := f.id
	f.mu.Unlock()
	err := m.OfferGroup(&events.CallOffer{
		BasicCallMeta: types.BasicCallMeta{CallID: id, From: f.creator, CallCreator: f.creator, GroupJID: f.group},
		Data: &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"call-id": id, "call-creator": f.creator, "group-jid": f.group},
			Content: []waBinary.Node{info}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
}

// strength is the share of the signal's energy at one frequency.
func strength(pcm []float32, hz float64) float64 {
	var re, im, total float64
	for i, v := range pcm {
		w := 2 * math.Pi * hz * float64(i) / SampleRate
		re += float64(v) * math.Cos(w)
		im += float64(v) * math.Sin(w)
		total += float64(v) * float64(v)
	}
	if total == 0 {
		return 0
	}
	return 2 * (re*re + im*im) / (float64(len(pcm)) * total)
}

// expectMix lets the call run and checks that everyone in it hears everyone
// else, and nobody who is not.
func (f *fakeCall) expectMix(what string) {
	f.t.Helper()
	time.Sleep(2 * time.Second)
	f.mu.Lock()
	for _, m := range f.members {
		m.heard = nil
	}
	f.mu.Unlock()
	time.Sleep(2 * time.Second)
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.members {
		if !m.in {
			continue
		}
		if n := len(m.heard); n < 3*SampleRate/2 || n > 5*SampleRate/2 {
			f.t.Errorf("%s: %s got %d samples in 2 s", what, m.jid.User, n)
		}
		for _, other := range f.members {
			got := strength(m.heard, other.hz)
			if want := other.in && other != m; want != (got > 0.02) {
				f.t.Errorf("%s: %s hears %s: %.3f, want %v", what, m.jid.User, other.jid.User, got, want)
			}
		}
	}
}

func (f *fakeCall) expectSharedEpoch(what string, tx uint32) {
	f.t.Helper()
	synctest.Wait()
	f.mu.Lock()
	in := slices.DeleteFunc(slices.Clone(f.members), func(m *member) bool { return !m.in })
	sent := f.epochs[tx]
	f.mu.Unlock()
	if sent != len(in)-1 {
		f.t.Errorf("%s: %d epoch stanzas for transaction %d, want one per other device", what, sent, tx)
	}
	var first []byte
	for _, m := range in {
		c := m.client.eng.lookup(f.id)
		if c == nil {
			f.t.Fatalf("%s: %s is not in the call", what, m.jid.User)
		}
		if first == nil {
			first = c.groupRawEpoch
		}
		if c.groupEpochTxID != tx || !bytes.Equal(first, c.groupRawEpoch) {
			f.t.Errorf("%s: %s is on epoch %d, want the shared %d", what, m.jid.User, c.groupEpochTxID, tx)
		}
	}
}

func TestDirectGroupCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCall{t: t, group: types.NewJID("123", types.GroupServer), epochs: map[uint32]int{}, relayIP: 1}
		a, b, c, d := f.join("1001", 400), f.join("1002", 700), f.join("1003", 1100), f.join("1004", 1700)
		f.creator = a.jid
		var users, devices []types.JID
		for _, m := range f.members {
			users, devices = append(users, m.jid.ToNonAD()), append(devices, m.jid)
		}
		// Someone without a reachable device must not stop the call.
		users = append(users, types.NewJID("1005", types.HiddenUserServer))
		if err := a.offerGroup(t.Context(), f.group, a.jid, users, devices); err != nil {
			t.Fatal(err)
		}
		// The ack numbers nothing and asks for a key nobody can receive yet.
		info := f.roster(a, waBinary.Attrs{"rekey": "1", "call-id": f.id, "call-creator": f.creator})
		a.Handle(&waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "type": "offer", "error": "207"},
			Content: []waBinary.Node{info, f.relayNode()}})
		accepted := false
		a.call.OnPeerAccept(func() { accepted = true })
		for _, m := range []*member{b, c, d} {
			f.invite(m)
		}
		time.Sleep(time.Second)
		for _, m := range f.members {
			if len(m.answers) != map[bool]int{true: 1}[m == a] || m.port != nil {
				t.Fatalf("%s sent %v while the call only rang", m.jid.User, m.answers)
			}
		}
		if accepted {
			t.Fatal("ringing counted as answered")
		}

		answer := func(m *member) {
			t.Helper()
			if err := m.AnswerGroup(t.Context(), f.id, false); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(m.answers, []string{"preaccept", "accept"}) {
				t.Fatalf("answered with %v", m.answers)
			}
		}
		answer(b)
		f.announce(a)
		f.allocate(b)
		if !accepted {
			t.Fatal("first member joining not reported")
		}
		answer(c)
		f.announce(a)
		f.allocate(c)
		f.expectSharedEpoch("three people", f.tx)
		f.expectMix("three people")

		answer(d)
		f.announce(b) // Anyone may be asked for the key.
		f.allocate(d)
		f.expectSharedEpoch("fourth joins", f.tx)
		f.expectMix("fourth joins")

		f.leave(b)
		b.Stop(f.id, "hangup")
		f.announce(c)
		f.expectSharedEpoch("one leaves", f.tx)
		f.expectMix("one leaves")
		if f.epochs[1] != 0 {
			t.Error("answered the key request in an invitation")
		}

		f.relayIP, f.relayTx = 2, 2
		f.allocate(a, c, d)
		f.expectMix("relay moves")
		for _, m := range []*member{a, c, d} {
			if m.port.addr != "192.0.2.2:3478" {
				t.Errorf("%s stayed on %s", m.jid.User, m.port.addr)
			}
		}

		// Only the service, the creator and members may steer the call.
		stranger := types.NewJID("999", types.HiddenUserServer)
		epoch := bytes.Clone(c.client.eng.lookup(f.id).groupRawEpoch)
		key, err := signaling.BuildGroupEncRekey(signaling.GroupEncRekeyParams{
			CallID: f.id, To: c.jid, CallCreator: f.creator, TransactionID: 99, RequestID: "x",
			DeviceKey: signaling.OfferDeviceKey{DeviceJid: c.jid, Ciphertext: make([]byte, 32), EncType: "msg"},
		})
		if err != nil {
			t.Fatal(err)
		}
		c.Handle(control(stranger, key.GetChildren()[0]))
		empty := waBinary.Node{Tag: "group_info", Attrs: waBinary.Attrs{"media": "audio", "transaction-id": "99", "connected-limit": "32"}}
		c.Handle(control(d.jid, update(f.id, f.creator, empty)))
		c.Handle(&events.CallTerminate{BasicCallMeta: types.BasicCallMeta{CallID: f.id, From: d.jid}})
		state := c.client.eng.lookup(f.id)
		if state == nil || !bytes.Equal(epoch, state.groupRawEpoch) || len(state.groupUpdate.Participants) != 4 {
			t.Fatal("an outsider or a single member changed the call")
		}

		// Dropped from the roster: the service has taken us out.
		f.leave(d)
		f.mu.Lock()
		f.tx++
		gone := control(GroupServiceJID(f.id), update(f.id, f.creator, f.roster(d, waBinary.Attrs{"transaction-id": strconv.Itoa(int(f.tx)), "connected-limit": "32"})))
		f.mu.Unlock()
		d.Handle(gone)
		for _, m := range []*member{a, c} {
			m.Handle(&events.CallTerminate{BasicCallMeta: types.BasicCallMeta{CallID: f.id, From: GroupServiceJID(f.id)}, Reason: "group_call_ended"})
		}
		synctest.Wait()
		for m, want := range map[*member]string{a: "group_call_ended", b: "hangup", c: "group_call_ended", d: reasonRemoved} {
			if m.ended != want || m.client.eng.lookup(f.id) != nil {
				t.Errorf("%s ended with %q, want %q", m.jid.User, m.ended, want)
			}
		}
	})
}

func TestDirectGroupRingingSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCall{t: t, id: "CALL", group: types.NewJID("123", types.GroupServer), epochs: map[uint32]int{},
			creator: types.JID{User: "1001", Server: types.HiddenUserServer, Device: 1}, tx: 5}
		m := f.join("1002", 400)
		meta := types.BasicCallMeta{CallID: f.id, From: f.creator, CallCreator: f.creator}
		f.invite(m)
		m.Handle(&events.CallRelayLatency{BasicCallMeta: meta, Data: &waBinary.Node{Tag: "relaylatency", Content: []waBinary.Node{
			{Tag: "te", Attrs: waBinary.Attrs{"latency": "1", "relay_name": "x"}, Content: []byte{1, 2, 3, 4, 5, 6}}}}})
		m.Handle(&events.CallReject{BasicCallMeta: types.BasicCallMeta{CallID: f.id, From: types.NewJID("1003", types.HiddenUserServer)}, Data: &waBinary.Node{Tag: "reject"}})
		if m.ended != "" || len(m.answers) != 0 {
			t.Fatal("reacted to someone else's call signalling", m.ended, m.answers)
		}
		// Picked up on the user's phone.
		phone := m.jid
		phone.Device = 0
		info := waBinary.Node{Tag: "group_info", Attrs: waBinary.Attrs{"media": "audio", "transaction-id": "6", "connected-limit": "32"},
			Content: []waBinary.Node{{Tag: "user", Attrs: waBinary.Attrs{"jid": phone, "state": "connected"},
				Content: []waBinary.Node{{Tag: "device", Attrs: waBinary.Attrs{"jid": phone, "pid": "4"}}}}}}
		m.Handle(control(GroupServiceJID(f.id), update(f.id, f.creator, info)))
		if m.ended != terminateReasonAcceptedElsewhere {
			t.Fatal(m.ended)
		}
		f.invite(m)
		m.Handle(&events.CallOffer{BasicCallMeta: meta, Data: &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"terminate_reason": "timeout"}}})
		if m.ended != "timeout" || len(m.answers) != 0 {
			t.Fatal(m.ended, m.answers)
		}
		// A video call must be accepted as one, or WhatsApp ends our side of it.
		f.invite(m)
		var accept waBinary.Node
		m.client.eng.sendCallNode = func(_ context.Context, n waBinary.Node) error { accept = n; return nil }
		if err := m.AnswerGroup(t.Context(), f.id, true); err != nil {
			t.Fatal(err)
		}
		if findChild(&accept, "accept") == nil || findChild(&accept, "video") == nil || m.call.IsVideo() {
			t.Fatal("video group call not accepted as audio-sending video call")
		}
		if err := m.AnswerGroup(t.Context(), f.id, true); err == nil {
			t.Fatal("answered twice")
		}
		m.Stop(f.id, "test")
	})
}

// If no device could be given the key, installing it locally would cut us off
// from the epoch the others still use.
func TestGroupEpochRetriesAfterTotalFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCall{t: t, id: "CALL", group: types.NewJID("123", types.GroupServer), epochs: map[uint32]int{}, tx: 5}
		a, b := f.join("1001", 400), f.join("1002", 700)
		f.creator = a.jid
		f.invite(b)
		if err := b.AnswerGroup(t.Context(), f.id, false); err != nil {
			t.Fatal(err)
		}
		a.in = true
		seal := b.group.seal
		b.group.seal = func(context.Context, types.JID, []byte) (sealedEpoch, error) {
			return sealedEpoch{}, errors.New("no session")
		}
		f.announce(b)
		synctest.Wait()
		if m := b.client.eng.lookup(f.id); m.hasGroupEpoch || b.Stats.EpochsMissed.Load() == 0 {
			t.Fatal("installed an epoch nobody else has")
		}
		b.group.seal = seal
		f.announce(nil)
		synctest.Wait()
		if m := b.client.eng.lookup(f.id); !m.hasGroupEpoch || len(f.epochs) != 1 {
			t.Fatal("owed epoch not sent with the next roster", f.epochs)
		}
		b.Stop(f.id, "test")
	})
}

func TestMergeGroupSnapshot(t *testing.T) {
	lid := func(u string, dev uint16) types.JID {
		return types.JID{User: u, Server: types.HiddenUserServer, Device: dev}
	}
	pn := types.NewJID("555", types.DefaultUserServer)
	pnDevice := pn
	pnDevice.Device = 2
	user := func(jid types.JID, state string, pid int) groupCallParticipant {
		p := groupCallParticipant{JID: jid.ToNonAD(), State: state, Devices: []groupCallDevice{{JID: jid}}}
		if pid >= 0 {
			p.Devices[0].PID, p.Devices[0].HasPID = uint32(pid), true
		}
		return p
	}
	aliased := user(lid("3", 2), "connected", 3)
	aliased.PN = pn
	current := groupCallUpdate{CallID: "x", TransactionID: 5, GroupJID: types.NewJID("1", types.GroupServer),
		Relay:        &groupCallRelay{TransactionID: 2, Key: []byte("a")},
		Participants: []groupCallParticipant{user(lid("1", 0), "connected", 0), user(lid("2", 1), "connected", 2), aliased}}

	byPhone := user(pnDevice, "connected", -1)
	byPhone.JID, byPhone.PN = lid("3", 0), pn
	next, changed := mergeGroupSnapshot(&current, groupCallUpdate{CallID: "x", TransactionID: 6, Participants: []groupCallParticipant{
		user(lid("1", 0), "connected", -1), user(lid("2", 1), "connected", -1), byPhone, user(lid("4", 0), "connected", 2),
	}})
	if !changed || next.Relay == nil || next.GroupJID.IsEmpty() {
		t.Fatal("lost the relay or group", next)
	}
	want := []groupCallDevice{{PID: 0, HasPID: true}, {}, {PID: 3, HasPID: true}, {PID: 2, HasPID: true}}
	for i, p := range next.Participants {
		if got := p.Devices[0]; got.PID != want[i].PID || got.HasPID != want[i].HasPID {
			t.Errorf("participant %d has PID %d/%v", i, got.PID, got.HasPID)
		}
	}
	if current.Participants[0].Devices[0].PID != 0 || !current.Participants[1].Devices[0].HasPID {
		t.Fatal("changed the committed snapshot")
	}

	// An old roster brings a new relay without bringing people back.
	next, changed = mergeGroupSnapshot(&next, groupCallUpdate{TransactionID: 3, Relay: &groupCallRelay{TransactionID: 3, Key: []byte("b")}})
	if !changed || next.TransactionID != 6 || next.Relay.TransactionID != 3 || len(next.Participants) != 4 {
		t.Fatal("bad relay-only update", next)
	}
	if _, changed = mergeGroupSnapshot(&next, groupCallUpdate{TransactionID: 3, Relay: &groupCallRelay{TransactionID: 1}}); changed {
		t.Fatal("went back to an old relay")
	}
	next, _ = mergeGroupSnapshot(&next, groupCallUpdate{TransactionID: 7, Relay: &groupCallRelay{TransactionID: 2}})
	if next.Relay.TransactionID != 3 {
		t.Fatal("new roster brought back an old relay")
	}
}
