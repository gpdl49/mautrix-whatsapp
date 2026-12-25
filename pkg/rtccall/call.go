package rtccall

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const (
	// leaveDelay is how long the ghost stays in the call after a crash.
	leaveDelay     = 30 * time.Second
	matrixTimeout  = 10 * time.Second
	cleanupTimeout = 20 * time.Second
)

type timings struct {
	leaveRestart time.Duration // how often the delayed leave is put off

	ringPoll time.Duration // while ringing, to notice a decline
	callPoll time.Duration // once answered; the SFU reports changes too
	minPoll  time.Duration // however many SFU events arrive

	// mediaGrace is how long the target may be without a media connection,
	// for example while changing networks.
	mediaGrace time.Duration
	// memberGrace is how long the target may be without a call membership
	// while still connected, or just after our own connection was restored.
	memberGrace time.Duration

	sfuResume time.Duration // time the SDK gets to resume a connection
	sfuGiveUp time.Duration // time without a connection before hanging up
	// sfuLateJoin is how long after a replacement a join by the old
	// connection can still arrive: the SDK's connect timeout and some slack.
	sfuLateJoin time.Duration
}

var defaultTimings = timings{
	leaveRestart: 8 * time.Second,
	ringPoll:     1500 * time.Millisecond,
	callPoll:     5 * time.Second,
	minPoll:      500 * time.Millisecond,
	mediaGrace:   20 * time.Second,
	memberGrace:  10 * time.Second,
	sfuResume:    10 * time.Second,
	sfuGiveUp:    45 * time.Second,
	sfuLateJoin:  sfuJoinTimeout + 5*time.Second,
}

// maxRetakes is how many times a call takes its identity back from a late
// join of a replaced connection.
const maxRetakes = 2

// mediaConn is a connection to the SFU. The only real one is sfuConn.
type mediaConn interface {
	present(identities map[string]bool) (here map[string]bool, working bool)
	status() (downSince time.Time, lost bool, reason livekit.DisconnectReason)
	send(packet []byte)
	close()
}

type connector func(ctx, life context.Context, log zerolog.Logger, tok sfuToken, rx *receiver, wake func()) (mediaConn, error)

// call is one MatrixRTC call the ghost is in.
type call struct {
	c      *Client
	key    callKey
	target id.UserID
	intent *appservice.IntentAPI
	log    zerolog.Logger

	life context.Context // ends with the call
	stop context.CancelFunc
	wg   sync.WaitGroup

	focus focus
	rx    *receiver
	tx    sendQueue
	kick  chan struct{} // asks watch to look again

	memberMu  sync.Mutex // serialises membership events, so that the clearing one is last
	joinedAt  time.Time
	expiresAt time.Time
	delay     id.DelayID
	tried     bool // a membership may exist

	initialVideo bool
	ring         id.EventID

	mu         sync.Mutex
	sfu        mediaConn
	restored   time.Time // when the SFU connection last came back
	reason     string
	answered   chan struct{}
	done       chan struct{}
	cleaned    chan struct{}
	cleanErr   error
	endOnce    sync.Once
	identities map[string]bool // every LiveKit identity seen for the target

	videoIdentities map[string]bool // live target memberships only
}

func newCall(c *Client, key callKey, target id.UserID) *call {
	k := &call{
		c: c, key: key, target: target, intent: c.intent(key.user),
		log: c.log.With().Stringer("call_room_id", key.room).Logger(),
		rx:  newReceiver(), kick: make(chan struct{}, 1),
		answered: make(chan struct{}), done: make(chan struct{}), cleaned: make(chan struct{}),
		identities: map[string]bool{},
	}
	k.life, k.stop = context.WithCancel(context.Background())
	return k
}

// setup joins and rings. Media comes first, so that nobody is rung for a call
// that cannot work.
func (k *call) setup(ctx context.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	if k.focus, err = k.c.discover(ctx, k.intent); err != nil {
		return err
	}
	tok, err := k.c.token(ctx, k.intent, k.key.room, k.focus)
	if err != nil {
		return err
	}
	if k.focus.URL == "" {
		k.focus.URL = tok.URL
	}
	sfu, err := k.c.connect(ctx, k.life, k.log, tok, k.rx, k.wake)
	if err != nil {
		return err
	}
	k.mu.Lock()
	k.sfu = sfu
	k.mu.Unlock()
	k.goSafe(func() error { return k.tx.sendLoop(k.life, k.send) })

	if err = ctx.Err(); err != nil {
		return err
	}
	member, err := k.join()
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if k.ring, err = sendRing(ctx, k.intent, k.key.room, k.target, member, k.callIntent()); err != nil {
		return err
	}
	k.log.Info().Stringer("ring_event_id", k.ring).Msg("Ringing on Matrix")
	k.goSafe(k.keepMembership)
	k.goSafe(k.keepSFU)
	k.goSafe(k.watch)
	if k.life.Err() != nil {
		return ErrEnded
	}
	return nil
}

// goSafe runs part of the call. If it fails, the call ends.
func (k *call) goSafe(fn func() error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.life.Err() != nil {
		return // clean may already be waiting
	}
	k.wg.Add(1)
	go func() {
		defer k.wg.Done()
		defer func() {
			if r := recover(); r != nil {
				k.log.Error().Str("panic", scrubText(fmt.Sprint(r))).Msg("Panic in Matrix call")
				k.end(reasonInternal)
			}
		}()
		if err := fn(); err != nil {
			k.log.Error().Err(scrub(err)).Msg("Matrix call failed")
			k.end(reasonInternal)
		}
	}()
}

func (k *call) wake() {
	select {
	case k.kick <- struct{}{}:
	default:
	}
}

func (k *call) send(packet []byte) {
	k.mu.Lock()
	sfu := k.sfu
	k.mu.Unlock()
	if sfu != nil {
		sfu.send(packet)
	}
}

// join publishes the membership, with a delayed event that clears it.
// The requests are not cancelled with the call: an aborted one may still be
// carried out, after the event that clears the membership.
func (k *call) join() (id.EventID, error) {
	k.memberMu.Lock()
	defer k.memberMu.Unlock()
	if k.life.Err() != nil {
		return "", ErrEnded
	}
	ctx, cancel := context.WithTimeout(context.Background(), matrixTimeout)
	defer cancel()
	k.tried = true
	if k.delay == "" {
		var err error
		if k.delay, err = scheduleLeave(ctx, k.intent, k.key.room); err != nil {
			k.log.Warn().Err(err).Msg("The homeserver does not accept delayed events, a crash would leave the caller in the call")
		}
	}
	evt, err := sendMembership(ctx, k.intent, k.key.room, k.focus, k.joinedAt, k.callIntent())
	if err != nil {
		return "", err
	}
	now := time.Now()
	if k.joinedAt.IsZero() {
		k.joinedAt = now
	}
	k.expiresAt = now.Add(memberExpiry)
	return evt, nil
}

// keepMembership restarts the delayed leave and renews the membership.
func (k *call) keepMembership() error {
	ticker := time.NewTicker(k.c.t.leaveRestart)
	defer ticker.Stop()
	for {
		select {
		case <-k.life.Done():
			return nil
		case <-ticker.C:
		}
		k.memberMu.Lock()
		delay, renew := k.delay, time.Until(k.expiresAt) < memberExpiry/4
		k.memberMu.Unlock()
		if delay != "" {
			ctx, cancel := context.WithTimeout(k.life, matrixTimeout)
			err := updateLeave(ctx, k.intent, delay, event.DelayActionRestart)
			cancel()
			if errors.Is(err, mautrix.MNotFound) || isStatus(err, 404) {
				// It has been sent, so the membership is gone.
				k.memberMu.Lock()
				k.delay = ""
				k.memberMu.Unlock()
				renew = true
			} else if err != nil && k.life.Err() == nil {
				k.log.Debug().Err(scrub(err)).Msg("Failed to restart delayed leave")
			}
		}
		if renew {
			if _, err := k.join(); err != nil && k.life.Err() == nil {
				k.log.Warn().Err(err).Msg("Failed to renew call membership")
			}
		}
	}
}

// keepSFU replaces the SFU connection when the SDK cannot restore it.
func (k *call) keepSFU() error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	var wasDown bool
	var replaced time.Time // when the connection was last replaced
	var retaken int
	for {
		select {
		case <-k.life.Done():
			return nil
		case <-ticker.C:
		}
		k.mu.Lock()
		sfu := k.sfu
		k.mu.Unlock()
		since, lost, reason := sfu.status()
		if since.IsZero() {
			if wasDown {
				wasDown = false
				k.markRestored()
			}
			continue
		}
		if !wasDown {
			wasDown = true
			k.log.Warn().Msg("Lost the connection to the SFU, reconnecting")
		}
		if lost && removedByServer(reason) {
			// Closing a connection does not stop a join its SDK already had
			// in flight. If that lands after the replacement has joined, the
			// SFU drops the replacement as a duplicate. The late one is
			// closed and says nothing, so take the identity back.
			late := reason == livekit.DisconnectReason_DUPLICATE_IDENTITY && !replaced.IsZero() &&
				time.Since(replaced) < k.c.t.sfuLateJoin && retaken < maxRetakes
			if !late {
				k.end(reasonSFURemoved)
				return nil
			}
			retaken++
			k.log.Warn().Int("retake", retaken).Msg("A replaced SFU connection joined late, taking the identity back")
		}
		if !lost && time.Since(since) < k.c.t.sfuResume {
			continue
		}
		go sfu.close()
		fresh, err := k.rejoin(since)
		if err != nil {
			if k.life.Err() == nil {
				k.log.Error().Err(scrub(err)).Msg("Could not reconnect to the SFU")
				k.end(reasonSFULost)
			}
			return nil
		}
		k.mu.Lock()
		k.sfu = fresh
		ended := k.life.Err() != nil
		k.mu.Unlock()
		if ended {
			fresh.close()
			return nil
		}
		wasDown = false
		replaced = time.Now()
		k.markRestored()
	}
}

func (k *call) markRestored() {
	k.mu.Lock()
	k.restored = time.Now()
	k.mu.Unlock()
	k.log.Info().Msg("Reconnected to the SFU")
	k.wake()
}

// rejoin gets a new token and connects again, until sfuGiveUp after since.
//
// It tries often at first: Element Call tries to come back for about two
// seconds, and gives up for good if the LiveKit room is not there again when
// the SFU answers. Only a new token creates it.
func (k *call) rejoin(since time.Time) (mediaConn, error) {
	ctx, cancel := context.WithDeadline(k.life, since.Add(k.c.t.sfuGiveUp))
	defer cancel()
	for {
		tok, err := k.c.token(ctx, k.intent, k.key.room, k.focus)
		if err == nil {
			var sfu mediaConn
			if sfu, err = k.c.connect(ctx, k.life, k.log, tok, k.rx, k.wake); err == nil {
				return sfu, nil
			}
		}
		k.log.Debug().Err(scrub(err)).Msg("Failed to rejoin the SFU")
		wait := 200 * time.Millisecond
		if time.Since(since) > 10*time.Second {
			wait = 3 * time.Second
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(wait):
		}
	}
}

// watch follows the target's call memberships and connections, and decides
// when the call is answered and when it is over.
func (k *call) watch() error {
	var (
		current         map[string]bool // identities of live memberships
		ownMissing      int
		partGone        time.Time
		memberGone      time.Time
		polled          time.Time
		lastDeclineScan time.Time
	)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-k.life.Done():
			return nil
		case <-k.kick:
		case <-timer.C:
		}
		answered := k.isAnswered()
		now := time.Now()

		// Events from the SFU come in bursts. Read the room at most twice a
		// second.
		if now.Sub(polled) >= k.c.t.minPoll {
			polled = now
			if members, own, err := k.readMembers(now); err != nil {
				k.log.Debug().Err(err).Msg("Failed to read call memberships")
			} else {
				current = members
				if own {
					ownMissing = 0
				} else if ownMissing++; ownMissing >= 2 {
					ownMissing = 0
					k.log.Debug().Msg("Call membership is missing, publishing it again")
					if _, err = k.join(); err != nil {
						k.log.Debug().Err(err).Msg("Failed to publish call membership")
					}
				}
			}
		}
		if !answered && now.Sub(lastDeclineScan) >= 2*k.c.t.minPoll {
			lastDeclineScan = now
			ctx, cancel := context.WithTimeout(k.life, matrixTimeout)
			no, err := declined(ctx, k.intent, k.key.room, k.ring, k.target)
			cancel()
			if err != nil {
				k.log.Debug().Err(err).Msg("Failed to look for a decline")
			} else if no {
				k.end(reasonDeclined)
				return nil
			}
		}

		k.mu.Lock()
		sfu, restored := k.sfu, k.restored
		k.videoIdentities = current
		for identity := range current {
			k.identities[identity] = true
		}
		known := make(map[string]bool, len(k.identities))
		for identity := range k.identities {
			known[identity] = true
		}
		k.mu.Unlock()
		k.rx.allow(known)
		here, working := sfu.present(known)
		downSince, _, _ := sfu.status()
		sfuUp := downSince.IsZero()

		inCall := false // connected with a live membership
		for identity := range here {
			inCall = inCall || current[identity]
		}
		if !answered {
			if sfuUp && inCall && working {
				k.log.Info().Msg("Answered on Matrix")
				k.mu.Lock()
				close(k.answered)
				k.mu.Unlock()
				answered = true
			}
		} else {
			memberGone = since(memberGone, len(current) == 0, now)
			partGone = since(partGone, sfuUp && len(here) == 0, now)
			settled := now.Sub(restored) > k.c.t.memberGrace
			switch {
			case !memberGone.IsZero() && (!partGone.IsZero() || !sfuUp) && settled,
				!memberGone.IsZero() && now.Sub(memberGone) > k.c.t.memberGrace:
				k.end(reasonRemoteLeft)
				return nil
			case !partGone.IsZero() && now.Sub(partGone) > k.c.t.mediaGrace && now.Sub(restored) > k.c.t.mediaGrace:
				k.end(reasonRemoteLost)
				return nil
			}
		}

		next := k.c.t.ringPoll
		if answered {
			next = k.c.t.callPoll
			if !memberGone.IsZero() || !partGone.IsZero() || !sfuUp {
				next = min(next, time.Second)
			}
		}
		timer.Reset(next)
	}
}

// since returns when a condition started, or zero if it does not hold.
func since(start time.Time, holds bool, now time.Time) time.Time {
	if !holds {
		return time.Time{}
	}
	if start.IsZero() {
		return now
	}
	return start
}

// readMembers returns the LiveKit identities of the target's live memberships
// and whether our own is there.
func (k *call) readMembers(now time.Time) (identities map[string]bool, own bool, err error) {
	ctx, cancel := context.WithTimeout(k.life, matrixTimeout)
	defer cancel()
	state, err := k.intent.StateAsArray(ctx, k.key.room)
	if err != nil {
		return nil, false, scrub(err)
	}
	identities = map[string]bool{}
	for _, evt := range state {
		if evt.Type.Type != memberEventType.Type || evt.StateKey == nil {
			continue
		}
		if evt.Sender == k.key.user && *evt.StateKey == memberStateKey(k.key.user) {
			own = len(memberIdentities(evt, now)) > 0
		} else if evt.Sender == k.target {
			for _, identity := range memberIdentities(evt, now) {
				identities[identity] = true
			}
		}
	}
	return
}

func (k *call) isAnswered() bool {
	select {
	case <-k.answered:
		return true
	default:
		return false
	}
}

// end ends the call and starts cleaning up. Only the first reason counts.
func (k *call) end(reason string) {
	k.endOnce.Do(func() {
		k.mu.Lock()
		k.reason = reason
		k.stop()
		k.mu.Unlock()
		close(k.done)
		k.log.Info().Str("reason", reason).Msg("Matrix call ended")
		go k.clean()
	})
}

// clean leaves the call. The membership goes first: that is what stops the
// ringing and tells clients the call is over.
func (k *call) clean() {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	err := k.leave(ctx)
	if err != nil {
		k.log.Warn().Err(err).Msg("Failed to clear call membership")
	}
	k.mu.Lock()
	k.cleanErr = err
	sfu := k.sfu
	k.mu.Unlock()
	if sfu != nil {
		sfu.close()
	}
	k.wg.Wait()
	// keepSFU may have swapped the connection while it was stopping.
	k.mu.Lock()
	last := k.sfu
	k.mu.Unlock()
	if last != nil && last != sfu {
		last.close()
	}
	k.c.forget(k)
	close(k.cleaned)
}

func (k *call) leave(ctx context.Context) (err error) {
	k.memberMu.Lock()
	defer k.memberMu.Unlock()
	if !k.tried {
		return nil
	}
	for wait := 500 * time.Millisecond; ; wait *= 2 {
		if err = clearMembership(ctx, k.intent, k.key.room); err == nil {
			break
		}
		if errors.Is(err, mautrix.MForbidden) || errors.Is(err, mautrix.MNotFound) {
			return nil // no longer in the room, so not in its call either
		}
		select {
		case <-ctx.Done():
			return err // the delayed event still clears it
		case <-time.After(wait):
		}
	}
	if k.delay != "" {
		if err := updateLeave(ctx, k.intent, k.delay, event.DelayActionCancel); err != nil {
			k.log.Debug().Err(scrub(err)).Msg("Failed to cancel delayed leave")
		}
	}
	return nil
}

// finish ends the call and waits for the cleanup.
func (k *call) finish(ctx context.Context, reason string) error {
	k.end(reason)
	select {
	case <-k.cleaned:
		k.mu.Lock()
		defer k.mu.Unlock()
		return k.cleanErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (k *call) endReason() string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.reason
}

// ringing is the call before it is answered.
type ringing struct{ k *call }

var _ callmedia.MatrixCall = ringing{}

func (r ringing) ID() string { return string(r.k.ring) }

func (r ringing) WaitAnswered(ctx context.Context) (callmedia.Leg, error) {
	select {
	case <-r.k.answered:
	case <-r.k.done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-r.k.done:
		if reason := r.k.endReason(); reason != reasonDeclined {
			return nil, fmt.Errorf("%w: %s", ErrEnded, reason)
		}
		return nil, ErrDeclined
	default:
		return leg(r), nil
	}
}

func (r ringing) Cancel(ctx context.Context) error { return r.k.finish(ctx, reasonCancelled) }

// leg is the call once answered.
type leg struct{ k *call }

var _ callmedia.Leg = leg{}

func (l leg) ID() string                       { return string(l.k.ring) }
func (l leg) Hangup(ctx context.Context) error { return l.k.finish(ctx, reasonHangup) }
func (l leg) Done() <-chan struct{}            { return l.k.done }
func (l leg) EndReason() string                { return l.k.endReason() }

func (l leg) ReadFrame(ctx context.Context) ([]float32, error) {
	return l.k.rx.read(ctx, l.k.done)
}

func (l leg) WriteFrame(frame []float32) error {
	if len(frame) != callmedia.FrameSamples {
		return errors.New("rtccall: wrong frame size")
	}
	select {
	case <-l.k.done:
		return ErrEnded
	default:
	}
	l.k.tx.push(frame)
	return nil
}
