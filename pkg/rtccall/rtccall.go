package rtccall

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// Errors returned by WaitAnswered.
var (
	// ErrDeclined means the target user declined the call.
	ErrDeclined = errors.New("rtccall: declined")
	// ErrEnded means the call ended before it was answered.
	ErrEnded = errors.New("rtccall: ended before it was answered")
)

// End reasons returned by EndReason.
const (
	reasonHangup     = "hangup"       // our side called Hangup
	reasonCancelled  = "cancelled"    // our side called Cancel
	reasonSetup      = "setup_failed" // Ring failed
	reasonDeclined   = "declined"     // the target declined the ring
	reasonRemoteLeft = "remote_left"  // the target left the call
	reasonRemoteLost = "remote_lost"  // the target's media connection went away and did not return
	reasonSFULost    = "sfu_lost"     // our own media connection could not be restored
	reasonSFURemoved = "sfu_removed"  // the SFU removed us, or another client took our identity
	reasonInternal   = "internal_error"
)

// Config is what New needs from the bridge.
type Config struct {
	// Intent returns the appservice intent of a ghost. Required.
	Intent func(id.UserID) *appservice.IntentAPI
	// AuthoriserURL overrides the MatrixRTC authoriser (lk-jwt-service) that
	// the homeserver advertises. It is also published in the ghost's call
	// membership, so Element must be able to reach it too.
	AuthoriserURL string
	// HTTPClient is used for the authoriser. Defaults to a client with a
	// 10 second timeout.
	HTTPClient *http.Client
	Log        zerolog.Logger
}

// Client joins MatrixRTC calls as the bridge's ghosts.
type Client struct {
	intent     func(id.UserID) *appservice.IntentAPI
	authoriser string
	http       *http.Client
	log        zerolog.Logger
	connect    connector
	t          timings

	mu    sync.Mutex
	calls map[callKey]*call
}

type callKey struct {
	room id.RoomID
	user id.UserID
}

var _ callmedia.MatrixCalls = (*Client)(nil)

// New returns a Client. It holds no connections until Ring is called, and
// needs no closing.
func New(cfg Config) *Client {
	silenceSDK()
	cl := cfg.HTTPClient
	if cl == nil {
		cl = &http.Client{Timeout: 10 * time.Second}
	}
	return &Client{
		intent:     cfg.Intent,
		authoriser: strings.TrimRight(cfg.AuthoriserURL, "/"),
		http:       cl,
		log:        cfg.Log.With().Str("call_side", "matrix").Logger(),
		connect:    connectSFU,
		t:          defaultTimings,
		calls:      map[callKey]*call{},
	}
}

// Ring implements callmedia.MatrixCalls.
func (c *Client) Ring(ctx context.Context, req callmedia.RingRequest) (callmedia.MatrixCall, error) {
	return c.ring(ctx, req, false)
}

func (c *Client) ring(ctx context.Context, req callmedia.RingRequest, initialVideo bool) (callmedia.MatrixCall, error) {
	key := callKey{id.RoomID(req.RoomID), id.UserID(req.ParticipantMXID)}
	if key.room == "" || key.user == "" || req.TargetMXID == "" || req.TargetMXID == req.ParticipantMXID {
		return nil, errors.New("rtccall: incomplete ring request")
	}
	k := newCall(c, key, id.UserID(req.TargetMXID))
	k.initialVideo = initialVideo
	c.mu.Lock()
	if c.calls[key] != nil {
		c.mu.Unlock()
		k.stop()
		return nil, errors.New("rtccall: this participant is already in a call in this room")
	}
	c.calls[key] = k
	c.mu.Unlock()

	if err := k.setup(ctx); err != nil {
		k.end(reasonSetup)
		// Give the undo a moment, but let a cancelled caller go: the undo
		// finishes in the background either way.
		select {
		case <-k.cleaned:
		case <-ctx.Done():
		}
		return nil, fmt.Errorf("rtccall: %w", scrub(err))
	}
	return ringing{k}, nil
}

func (c *Client) forget(k *call) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.calls[k.key] == k {
		delete(c.calls, k.key)
	}
}

// ClearStale clears any call membership a ghost left behind in a room, for
// example after a crash. It is safe to call when there is none. It must not be
// called while a call by that ghost in that room is running in this process.
//
// It is only needed for rooms the bridge keeps. Memberships also clear
// themselves within leaveDelay of a crash if the homeserver supports delayed
// events, and end when the room is emptied.
func (c *Client) ClearStale(ctx context.Context, roomID, participantMXID string) error {
	key := callKey{id.RoomID(roomID), id.UserID(participantMXID)}
	c.mu.Lock()
	active := c.calls[key] != nil
	c.mu.Unlock()
	if active {
		return errors.New("rtccall: call in progress")
	}
	intent := c.intent(key.user)
	state, err := intent.StateAsArray(ctx, key.room)
	if err != nil {
		return scrub(err)
	}
	var errs []error
	for _, evt := range state {
		if evt.Type.Type != memberEventType.Type || evt.Sender != key.user || evt.StateKey == nil || len(evt.Content.Raw) == 0 {
			continue
		}
		if _, err = intent.SendStateEvent(ctx, key.room, memberEventType, *evt.StateKey, struct{}{}); err != nil {
			errs = append(errs, scrub(err))
		}
	}
	return errors.Join(errs...)
}
