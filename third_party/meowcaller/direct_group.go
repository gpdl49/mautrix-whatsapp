// Local bridge adapter: group calls on the Direct path. Upstream's raw path is
// left alone. The snapshot rules follow what whatsapp-rust observed on live
// calls (oxidezap/whatsapp-rust#1602, agent_docs/voip_group_calls.md at
// fa99009a5) and whatsmeow-voip's signaling/group_state.go.
package meowcaller

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

const (
	participantConnected = "connected"
	// MaxGroupTargets is how many other people one group call can ring.
	MaxGroupTargets = 31

	maxEarlyEpochs = 8
	reasonRemoved  = "removed"
)

// directGroup is the group half of a Direct. Its mutex orders everything that
// changes the roster or the epoch, and is always taken before engine.mu.
type directGroup struct {
	mu sync.Mutex
	// joined: a roster has listed this device as connected.
	joined bool
	// An epoch WhatsApp asked us for and we have not sent. A zero transaction
	// means the request came before the first numbered roster.
	rekeyOwed bool
	rekeyTx   uint32
	rekeying  bool
	// The newest transaction we took on. A repeated request for it must not
	// produce a second, conflicting epoch.
	rekeyTaken uint32
	// Epochs from people no roster has listed yet: theirs can overtake it.
	early []*signaling.CallControlEnvelope

	// Replaced in tests, which have no Signal sessions.
	seal func(ctx context.Context, to types.JID, key []byte) (sealedEpoch, error)
	open func(context.Context, *signaling.CallControlEnvelope) ([]byte, error)
}

type sealedEpoch struct {
	ciphertext, identity []byte
	encType              string
}

// GroupServiceJID is the address of WhatsApp's service for one group call.
func GroupServiceJID(callID string) types.JID { return types.NewJID(callID, "call") }

// PlaceGroup starts a group-bound audio call and rings exactly these members.
// Members without a reachable device are left out. Errors carry no JIDs.
func (d *Direct) PlaceGroup(ctx context.Context, group types.JID, targets []types.JID) error {
	e := d.client.eng
	wa := e.c.wa
	self := wa.Store.GetLID()
	if self.IsEmpty() {
		return errors.New("meowcaller: no own LID on this session")
	}
	users := []types.JID{self.ToNonAD()}
	seen := map[types.JID]bool{users[0]: true}
	for _, target := range targets {
		lid, err := resolvePeerLID(ctx, wa, target.ToNonAD().String())
		if ctx.Err() != nil {
			return ctx.Err()
		} else if err != nil {
			continue
		}
		if lid = lid.ToNonAD(); !seen[lid] {
			seen[lid] = true
			users = append(users, lid)
		}
	}
	if len(users) > MaxGroupTargets+1 {
		return fmt.Errorf("meowcaller: a group call can ring at most %d people", MaxGroupTargets)
	}
	devices, err := wa.GetUserDevices(ctx, users)
	if err != nil {
		return fmt.Errorf("meowcaller: group device discovery: %w", err)
	}
	return d.offerGroup(ctx, group, self, users, devices)
}

func (d *Direct) offerGroup(ctx context.Context, group, self types.JID, users, devices []types.JID) error {
	e := d.client.eng
	byUser := make(map[types.JID][]signaling.GroupCallDevice, len(users))
	for _, device := range devices {
		if user := device.ToNonAD(); user != self.ToNonAD() {
			byUser[user] = append(byUser[user], signaling.GroupCallDevice{JID: device})
		}
	}
	byUser[self.ToNonAD()] = []signaling.GroupCallDevice{{
		JID: self, CapabilityVersion: 1, Capability: append([]byte(nil), signaling.CapabilityOffer...),
	}}
	var participants []signaling.GroupCallParticipant
	var rung []types.JID
	for _, user := range users {
		if len(byUser[user]) == 0 {
			continue
		}
		participants = append(participants, signaling.GroupCallParticipant{JID: user, Devices: byUser[user]})
		if user != self.ToNonAD() {
			rung = append(rung, user)
		}
	}
	if len(rung) < 2 {
		return errors.New("meowcaller: a group call needs at least two reachable members")
	}
	callID := newCallID()
	node, err := signaling.BuildInitialGroupOffer(signaling.InitialGroupOfferParams{
		CallID: callID, CallCreator: self, GroupJID: group, Participants: participants,
	})
	if err != nil {
		return errors.New("meowcaller: could not build group offer")
	}
	node.Attrs["id"] = e.nextCallNodeID()
	call := &Call{eng: e, id: callID, peer: rung[0], phase: CallPhaseCalling, groupState: selectedGroupCallState(rung)}
	e.mu.Lock()
	m := e.entry(callID)
	m.call, m.group, m.direction = call, true, CallDirectionOutgoing
	m.selfLID, m.peerLID = self.String(), rung[0].String()
	m.creator, m.from = self, GroupServiceJID(callID)
	e.mu.Unlock()
	if !d.attach(call, Route{ID: callID, To: GroupServiceJID(callID), Creator: self}) {
		e.finishCall(callID, "cancelled")
		return errors.New("meowcaller: call cancelled")
	}
	if err = e.transmitCallNode(ctx, node); err != nil {
		e.finishCall(callID, "offer_failed")
		return fmt.Errorf("meowcaller: send group offer: %w", err)
	}
	return nil
}

// OfferGroup registers a group call this device was invited into. It sends
// nothing: until AnswerGroup, WhatsApp hears nothing at all from us.
func (d *Direct) OfferGroup(ev *events.CallOffer) error {
	e := d.client.eng
	snapshot, isGroup, err := signaling.ParseGroupInviteSnapshot(ev.Data)
	if err != nil {
		return errors.New("meowcaller: unusable group offer")
	} else if !isGroup {
		return errors.New("meowcaller: not a group offer")
	}
	creator := ev.CallCreator
	if creator.IsEmpty() {
		creator = snapshot.CallCreator
	}
	if creator.IsEmpty() || (!ev.GroupJID.IsEmpty() && !snapshot.GroupJID.IsEmpty() && ev.GroupJID != snapshot.GroupJID) {
		return errors.New("meowcaller: group offer identity mismatch")
	}
	call := &Call{eng: e, id: ev.CallID, peer: creator, phase: CallPhaseRinging}
	e.mu.Lock()
	m := e.entry(ev.CallID)
	m.call, m.group, m.direction = call, true, CallDirectionIncoming
	m.selfLID, m.peerLID = e.c.wa.Store.GetLID().String(), creator.String()
	m.creator, m.from = creator, GroupServiceJID(ev.CallID)
	e.mu.Unlock()
	d.applyGroup(groupCallUpdateFromSignaling(*snapshot))
	if !d.attach(call, Route{ID: ev.CallID, To: GroupServiceJID(ev.CallID), Creator: creator}) {
		e.finishCall(ev.CallID, "cancelled")
		return errors.New("meowcaller: call cancelled")
	}
	return nil
}

// AnswerGroup joins the ringing group call. WhatsApp sends the relay only after
// both the preaccept and the accept. It ends an audio-only join of a video call,
// so a video call is accepted as one; no video is ever sent.
func (d *Direct) AnswerGroup(ctx context.Context, callID string, video bool) error {
	e := d.client.eng
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || !m.group || m.acceptSent || m.acceptInFlight {
		e.mu.Unlock()
		return errors.New("meowcaller: group call is not ringing")
	}
	m.acceptInFlight = true
	call, creator := m.call, m.creator
	e.mu.Unlock()

	err := func() error {
		pre, err := signaling.BuildActiveGroupPreaccept(callID, creator, e.nextCallNodeID(), video)
		if err != nil {
			return err
		}
		if err = e.transmitCallNode(ctx, pre); err != nil {
			return fmt.Errorf("meowcaller: send group preaccept: %w", err)
		}
		accept, err := signaling.BuildActiveGroupAccept(callID, creator, e.nextCallNodeID(), video)
		if err != nil {
			return err
		}
		if err = e.transmitCallNode(ctx, accept); err != nil {
			return fmt.Errorf("meowcaller: send group accept: %w", err)
		}
		return nil
	}()
	e.mu.Lock()
	m.acceptInFlight, m.acceptSent = false, err == nil
	e.mu.Unlock()
	if err != nil {
		return err
	}
	call.setPhase(CallPhaseConnecting)
	d.payRekey(callID)
	e.maybeStartMedia(callID)
	return nil
}

// handleGroup takes every event for a group call and reports whether it did.
func (d *Direct) handleGroup(event any) bool {
	e := d.client.eng
	group := func(id string) *engineCall {
		if m := e.lookup(id); m != nil && m.group {
			return m
		}
		return nil
	}
	switch ev := event.(type) {
	case *events.CallOffer:
		m := group(ev.CallID)
		if m == nil {
			return false
		}
		attrs := ev.Data.AttrGetter()
		reason := attrs.OptionalString("terminate_reason")
		if (reason != "" || attrs.OptionalString("is_call_ended") == "1") && !d.inGroup(m) {
			e.finishCall(ev.CallID, reason)
		}
		return true
	case *events.UnknownCallEvent:
		envelope, err := signaling.ParseCallControlEnvelope(ev.Node)
		if err != nil || group(envelope.CallID) == nil {
			return true
		}
		switch envelope.Action.Tag {
		case "group_update":
			d.onGroupUpdate(envelope)
		case "enc_rekey":
			d.onGroupEpoch(envelope)
		}
		return true
	case *events.CallTerminate:
		m := group(ev.CallID)
		if m == nil {
			return false
		}
		// One member hanging up must not end the call for everyone.
		if d.fromCallAuthority(m, ev.CallID, ev.From) || d.fromSelf(m, ev.From) {
			e.onTerminate(ev.CallID, ev.Reason)
		}
		return true
	case *events.CallTransport:
		return group(ev.CallID) != nil // The relay comes with the roster.
	case *events.CallRelayLatency:
		m := group(ev.CallID)
		if m == nil {
			return false
		}
		if d.inGroup(m) {
			e.onRelayLatency(ev)
		}
		return true
	case *waBinary.Node:
		return d.onGroupAck(ev)
	}
	return false
}

// inGroup: we started the call or have accepted it. Before that, nothing about
// it may be sent.
func (d *Direct) inGroup(m *engineCall) bool {
	d.client.eng.mu.Lock()
	defer d.client.eng.mu.Unlock()
	return m.direction == CallDirectionOutgoing || m.acceptSent
}

func sameUser(a, b types.JID) bool { return !a.IsEmpty() && a.ToNonAD() == b.ToNonAD() }

func (d *Direct) fromSelf(m *engineCall, from types.JID) bool {
	self, _ := types.ParseJID(m.selfLID)
	store := d.client.wa
	return sameUser(from, self) || (store != nil && sameUser(from, store.Store.GetJID()))
}

// fromCallAuthority accepts WhatsApp's call service and the call's creator.
func (d *Direct) fromCallAuthority(m *engineCall, callID string, from types.JID) bool {
	return from.ToNonAD() == GroupServiceJID(callID) || sameUser(from, m.creator)
}

func (d *Direct) onGroupUpdate(envelope *signaling.CallControlEnvelope) {
	m := d.client.eng.lookup(envelope.CallID)
	if m == nil || !d.fromCallAuthority(m, envelope.CallID, envelope.From) {
		return
	}
	if parsed, err := signaling.ParseGroupUpdate(&envelope.Action); err == nil {
		update := groupCallUpdateFromSignaling(*parsed)
		if d.rosterUpdateAllowed(m, envelope.CallID, envelope.From, update) { // homestacks: roster authority
			d.applyGroup(update)
		}
	}
}

// IsGroupAck reports whether an ack carries a group call's roster.
func IsGroupAck(ack *waBinary.Node) bool { return findChild(ack, "group_info") != nil }

// onGroupAck applies the roster in the ack of a group offer. The server may
// number neither the roster nor its limits yet, which upstream's parser requires.
func (d *Direct) onGroupAck(ack *waBinary.Node) bool {
	e := d.client.eng
	var callID string
	var creator types.JID
	e.mu.Lock()
	for id, m := range e.calls {
		if m.group {
			callID, creator = id, m.creator
		}
	}
	e.mu.Unlock()
	if callID == "" {
		return false
	}
	if !IsGroupAck(ack) {
		return true
	}
	defaults := waBinary.Attrs{
		"call-id": callID, "call-creator": creator, "transaction-id": "0", "connected-limit": "0", "media": "audio",
	}
	filled := *ack
	children := append([]waBinary.Node(nil), ack.GetChildren()...)
	for i := range children {
		if children[i].Tag != "group_info" {
			continue
		}
		attrs := waBinary.Attrs{}
		for k, v := range defaults {
			attrs[k] = v
		}
		for k, v := range children[i].Attrs {
			attrs[k] = v
		}
		children[i].Attrs = attrs
	}
	filled.Content = children
	update, _, err := signaling.ParseInitialGroupCallAck(&filled)
	if err == nil && update.CallID == callID {
		d.applyGroup(groupCallUpdateFromSignaling(*update))
	}
	return true
}

// applyGroup merges one snapshot into the call and acts on the result.
func (d *Direct) applyGroup(update groupCallUpdate) {
	e := d.client.eng
	id := update.CallID
	d.group.mu.Lock()
	e.mu.Lock()
	m := e.calls[id]
	if m == nil || !m.group {
		e.mu.Unlock()
		d.group.mu.Unlock()
		return
	}
	next, changed := mergeGroupSnapshot(m.groupUpdate, update)
	receivers := m.groupReceivers
	e.mu.Unlock()
	if changed && receivers != nil {
		if err := receivers.reapplyRoster(next); err != nil {
			e.c.log.Debug().Err(err).Msg("apply group media roster failed")
			d.group.mu.Unlock()
			return
		}
	}
	e.mu.Lock()
	if e.calls[id] != m {
		e.mu.Unlock()
		d.group.mu.Unlock()
		return
	}
	if changed {
		m.groupUpdate = &next
	}
	call, answered := m.call, m.acceptSent || m.acceptInFlight || m.direction == CallDirectionOutgoing
	self, others, elsewhere := groupPresence(next, m.selfLID)
	outgoing := m.direction == CallDirectionOutgoing
	e.mu.Unlock()

	end := ""
	switch {
	case !changed:
	case self && !elsewhere:
		d.group.joined = true
	case d.group.joined:
		end = reasonRemoved
	case elsewhere && !answered:
		end = terminateReasonAcceptedElsewhere
	}
	tx := update.TransactionID
	if update.RekeyRequested && answered && tx >= next.TransactionID && (tx == 0 || tx > d.group.rekeyTaken) {
		d.group.rekeyOwed, d.group.rekeyTx = true, tx
	}
	d.group.mu.Unlock()

	if end != "" {
		e.finishCall(id, end)
		return
	}
	if changed && call != nil {
		call.setGroupState(groupCallStateFromUpdate(next))
	}
	if changed && outgoing && others > 0 && call != nil {
		call.markPeerAccepted()
	}
	if changed {
		d.group.mu.Lock()
		early := d.group.early
		d.group.early = nil
		d.group.mu.Unlock()
		for _, envelope := range early {
			d.onGroupEpoch(envelope)
		}
	}
	d.payRekey(id)
	e.nudgeGroupRelay(id)
	e.maybeStartMedia(id)
}

// groupPresence reports whether our account is connected, how many other people
// are, and whether the account is there only through another of its devices.
func groupPresence(update groupCallUpdate, selfLID string) (self bool, others int, elsewhere bool) {
	own, _ := types.ParseJID(selfLID)
	selfID := rtp.FormatE2ESrtpParticipantID(selfLID)
	for _, p := range update.Participants {
		if p.State != participantConnected {
			continue
		}
		if !sameUser(p.JID, own) {
			others++
			continue
		}
		self, elsewhere = true, len(p.Devices) > 0
		for _, device := range p.Devices {
			elsewhere = elsewhere && rtp.FormatE2ESrtpParticipantID(device.JID.String()) != selfID
		}
	}
	return
}

// mergeGroupSnapshot combines the committed snapshot with a received one.
//   - The roster only moves to a higher transaction. At the same one, it may
//     gain PIDs it lacked.
//   - A PID left out for a device means it did not change.
//   - The relay has its own transaction numbers. A snapshot without one keeps
//     the current relay, and an older roster can still bring a newer relay.
func mergeGroupSnapshot(current *groupCallUpdate, update groupCallUpdate) (groupCallUpdate, bool) {
	next := cloneGroupCallUpdate(update)
	if current == nil {
		return next, true
	}
	if update.TransactionID <= current.TransactionID && current.TransactionID != 0 {
		return completeGroupSnapshot(*current, update)
	}
	if next.CallCreator.IsEmpty() {
		next.CallCreator = current.CallCreator
	}
	if next.GroupJID.IsEmpty() {
		next.GroupJID = current.GroupJID
	}
	known := make(map[types.JID]uint32)
	eachDevice(*current, func(p *groupCallParticipant, dev *groupCallDevice) {
		if dev.HasPID {
			known[dev.JID] = dev.PID
			if alias, ok := aliasDevice(*p, dev.JID); ok {
				known[alias] = dev.PID
			}
		}
	})
	taken := make(map[uint32]bool)
	eachDevice(next, func(_ *groupCallParticipant, dev *groupCallDevice) {
		if dev.HasPID {
			taken[dev.PID] = true
		}
	})
	eachDevice(next, func(p *groupCallParticipant, dev *groupCallDevice) {
		if dev.HasPID || p.State != participantConnected {
			return
		}
		pid, ok := known[dev.JID]
		if alias, hasAlias := aliasDevice(*p, dev.JID); !ok && hasAlias {
			pid, ok = known[alias]
		}
		if ok && !taken[pid] {
			dev.PID, dev.HasPID, taken[pid] = pid, true, true
		}
	})
	if current.Relay != nil && (next.Relay == nil || next.Relay.TransactionID <= current.Relay.TransactionID) {
		next.Relay = cloneGroupCallUpdate(*current).Relay
	}
	return next, true
}

func eachDevice(update groupCallUpdate, fn func(*groupCallParticipant, *groupCallDevice)) {
	for i := range update.Participants {
		p := &update.Participants[i]
		for j := range p.Devices {
			fn(p, &p.Devices[j])
		}
	}
}

// aliasDevice maps a device between its owner's LID and phone number.
func aliasDevice(p groupCallParticipant, device types.JID) (types.JID, bool) {
	if p.PN.IsEmpty() {
		return types.EmptyJID, false
	}
	var alias types.JID
	switch {
	case sameUser(device, p.JID):
		alias = p.PN.ToNonAD()
	case sameUser(device, p.PN):
		alias = p.JID.ToNonAD()
	default:
		return types.EmptyJID, false
	}
	alias.Device = device.Device
	return alias, true
}

// reapplyRoster is ApplyGroupUpdate for a merged snapshot, which can change
// without the transaction moving.
func (r *participantReceiveRegistry) reapplyRoster(update groupCallUpdate) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byDeviceID == nil || (r.hasGroupUpdate && update.TransactionID < r.transactionID) {
		return nil
	}
	prepared, err := r.prepareGroupUpdateLocked(update)
	if err != nil {
		return err
	}
	r.commitGroupUpdateLocked(prepared)
	prepared.clear(false)
	return nil
}

// syncGroupReceivers catches up on a roster or epoch that arrived while the
// media loop was publishing its receivers. A no-op outside Direct.
func (e *engine) syncGroupReceivers(callID string) {
	d := e.direct
	if d == nil {
		return
	}
	d.group.mu.Lock()
	defer d.group.mu.Unlock()
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || m.groupReceivers == nil || m.groupUpdate == nil {
		e.mu.Unlock()
		return
	}
	receivers, roster := m.groupReceivers, cloneGroupCallUpdate(*m.groupUpdate)
	tx, key := m.groupEpochTxID, append([]byte(nil), m.groupRawEpoch...)
	e.mu.Unlock()
	defer clear(key)
	err := receivers.reapplyRoster(roster)
	if err == nil && len(key) != 0 {
		err = receivers.ApplyGroupRawEpoch(tx, key)
	}
	if err != nil {
		e.c.log.Debug().Err(err).Msg("sync group receivers failed")
	}
}

// onGroupEpoch installs an epoch another member sent. Everyone in the call
// shares it, so only the creator or someone on the roster may supply one.
func (d *Direct) onGroupEpoch(envelope *signaling.CallControlEnvelope) {
	e := d.client.eng
	e.mu.Lock()
	m := e.calls[envelope.CallID]
	allowed := m != nil && sameUser(envelope.From, m.creator)
	if m != nil && m.groupUpdate != nil {
		for _, p := range m.groupUpdate.Participants {
			allowed = allowed || sameUser(envelope.From, p.JID) || sameUser(envelope.From, p.PN)
		}
	}
	e.mu.Unlock()
	if !allowed {
		d.group.mu.Lock()
		if len(d.group.early) < maxEarlyEpochs {
			d.group.early = append(d.group.early, envelope)
		}
		d.group.mu.Unlock()
		return
	}
	rekey, err := signaling.ParseGroupCallEncRekey(&envelope.Action)
	if err != nil {
		return
	}
	open := d.group.open
	if open == nil {
		open = d.openEpoch
	}
	key, err := open(d.ctx, envelope)
	if err != nil {
		e.c.log.Debug().Err(err).Msg("group epoch could not be opened")
		return
	}
	defer clear(key)
	d.group.mu.Lock()
	err = e.installGroupEpoch(rekey.CallID, rekey.TransactionID, key)
	d.group.mu.Unlock()
	if err != nil {
		e.c.log.Debug().Err(err).Msg("group epoch not installed")
	}
}

func (d *Direct) openEpoch(ctx context.Context, envelope *signaling.CallControlEnvelope) ([]byte, error) {
	enc := envelope.Action.GetChildByTag("enc")
	plaintext, _, err := d.client.wa.DangerousInternals().DecryptDM(
		ctx, &enc, envelope.From, enc.AttrGetter().String("type") == "pkmsg", envelope.Timestamp)
	if err != nil {
		return nil, err
	}
	defer clear(plaintext)
	var message waE2E.Message
	if err = proto.Unmarshal(plaintext, &message); err != nil {
		return nil, err
	}
	key := message.GetCall().GetCallKey()
	if len(key) != 32 {
		return nil, errors.New("meowcaller: group epoch has the wrong size")
	}
	return key, nil
}

func (d *Direct) sealEpoch(ctx context.Context, to types.JID, key []byte) (sealedEpoch, error) {
	wa := d.client.wa
	ciphertext, encType, needIdentity, err := encryptCallKeyForDevice(ctx, wa, to, key)
	if err != nil {
		return sealedEpoch{}, err
	}
	sealed := sealedEpoch{ciphertext: ciphertext, encType: encType}
	// A device with no session yet cannot read a pkmsg without our identity.
	if needIdentity {
		if sealed.identity, err = proto.Marshal(wa.Store.Account); err != nil {
			return sealedEpoch{}, err
		}
	}
	return sealed, nil
}

// payRekey sends an owed epoch from its own goroutine, one at a time: it does
// network round trips, and event handlers hold up the login's other traffic.
func (d *Direct) payRekey(callID string) {
	d.group.mu.Lock()
	defer d.group.mu.Unlock()
	if !d.group.rekeyOwed || d.group.rekeying {
		return
	}
	d.group.rekeying = true
	go func() {
		defer d.client.eng.recoverMedia(callID)
		for d.sendEpoch(callID) {
		}
	}()
}

// sendEpoch reports whether it sent one, in which case another may be owed.
func (d *Direct) sendEpoch(callID string) bool {
	e := d.client.eng
	d.group.mu.Lock()
	e.mu.Lock()
	var roster groupCallUpdate
	var to []types.JID
	m := e.calls[callID]
	if m != nil && m.groupUpdate != nil && d.ctx.Err() == nil && (m.direction == CallDirectionOutgoing || m.acceptSent) {
		roster = cloneGroupCallUpdate(*m.groupUpdate)
		self, _ := types.ParseJID(m.selfLID)
		to = groupRekeyRecipients(roster, self)
	}
	e.mu.Unlock()
	tx := d.group.rekeyTx
	if tx == 0 {
		tx = roster.TransactionID
	}
	if !d.group.rekeyOwed || tx == 0 || len(to) == 0 {
		// Still owed: the next roster tries again.
		d.group.rekeying = false
		d.group.mu.Unlock()
		return false
	}
	previous := d.group.rekeyTaken
	d.group.rekeyOwed, d.group.rekeyTaken = false, max(previous, tx)
	d.group.mu.Unlock()

	key := make([]byte, 32)
	defer clear(key)
	_, _ = rand.Read(key)
	seal := d.group.seal
	if seal == nil {
		seal = d.sealEpoch
	}
	sent := 0
	for _, device := range to {
		sealed, err := seal(d.ctx, device, key)
		if err != nil {
			continue
		}
		node, err := signaling.BuildGroupEncRekey(signaling.GroupEncRekeyParams{
			CallID: callID, To: device, CallCreator: m.creator, TransactionID: tx, RequestID: e.nextCallNodeID(),
			DeviceKey: signaling.OfferDeviceKey{DeviceJid: device, Ciphertext: sealed.ciphertext, EncType: sealed.encType},
		})
		if err != nil {
			continue
		}
		if len(sealed.identity) > 0 {
			action := &node.GetChildren()[0]
			action.Content = append(action.GetChildren(), waBinary.Node{Tag: "device-identity", Content: sealed.identity})
		}
		if e.transmitCallNode(d.ctx, node) == nil {
			sent++
		}
	}
	if sent < len(to) {
		// Those devices can't hear us or each other until the next epoch.
		e.c.log.Debug().Int("sent", sent).Int("wanted", len(to)).Msg("group epoch did not reach every device")
	}
	d.Stats.EpochsMissed.Add(uint64(len(to) - sent))
	d.group.mu.Lock()
	defer d.group.mu.Unlock()
	if sent == 0 {
		// Nobody has it, so the next roster can try again from scratch.
		d.group.rekeyOwed, d.group.rekeyTaken, d.group.rekeying = true, previous, false
		return false
	}
	_ = e.installGroupEpoch(callID, tx, key)
	return true
}
