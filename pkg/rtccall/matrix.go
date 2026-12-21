package rtccall

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var (
	memberEventType       = event.Type{Type: "org.matrix.msc3401.call.member", Class: event.StateEventType}
	notificationEventType = event.Type{Type: "org.matrix.msc4075.rtc.notification", Class: event.MessageEventType}
	declineEventTypes     = map[string]bool{"org.matrix.msc4310.rtc.decline": true, "m.rtc.decline": true}
)

const (
	// deviceID names the bridge in call memberships. Nothing checks it against
	// the user's devices, and a ghost has none. It is fixed so that a ghost
	// has one state key per room.
	deviceID = "WHATSAPPCALL"
	// slotID is the room's own call, as opposed to one inside another app.
	slotID = "m.call#ROOM"

	// memberExpiry is how long a membership counts if nothing renews it. It
	// is the last resort when delayed events do not work.
	memberExpiry = 4 * time.Hour
	// defaultExpiry applies to memberships without an expires field.
	defaultExpiry = 4 * time.Hour
	// ringLifetime is how long clients may ring. Clearing the membership
	// stops them sooner. It matches matrix-js-sdk's default.
	ringLifetime = 90 * time.Second
)

// focus is a LiveKit transport, as advertised by the homeserver and as
// published in a call membership.
type focus struct {
	Type       string `json:"type"`
	Alias      string `json:"livekit_alias,omitzero"`
	ServiceURL string `json:"livekit_service_url,omitzero"`
	URL        string `json:"url,omitzero"`
}

type focusActive struct {
	Type      string `json:"type"`
	Selection string `json:"focus_selection"`
}

// memberContent is the content of a call membership state event. An empty
// object means not in the call.
type memberContent struct {
	Application  string      `json:"application"`
	CallID       string      `json:"call_id"`
	Scope        string      `json:"scope"`
	DeviceID     string      `json:"device_id"`
	MembershipID string      `json:"membershipID"`
	Expires      int64       `json:"expires"`
	CreatedTS    int64       `json:"created_ts,omitzero"` // omitempty keeps a zero in JSON v2, which mautrix uses
	Intent       string      `json:"m.call.intent"`
	FocusActive  focusActive `json:"focus_active"`
	Foci         []focus     `json:"foci_preferred"`
}

type relation struct {
	Type    string     `json:"rel_type"`
	EventID id.EventID `json:"event_id"`
}

type notificationContent struct {
	SlotID   string         `json:"slot_id"`
	Mentions event.Mentions `json:"m.mentions"`
	Type     string         `json:"notification_type"`
	Relates  relation       `json:"m.relates_to"`
	SenderTS int64          `json:"sender_ts"`
	Lifetime int64          `json:"lifetime"`
	Intent   string         `json:"m.call.intent"`
}

func memberStateKey(user id.UserID) string {
	// The underscore gets it past the rule that a state key starting with @
	// must be the sender's own ID.
	return fmt.Sprintf("_%s_%s_m.call", user, deviceID)
}

func membershipID(user id.UserID, device string) string {
	return string(user) + ":" + device
}

// hashedIdentity is the LiveKit identity given out by the newer token
// endpoint: unpadded base64 of the SHA-256 of ["user","member"].
func hashedIdentity(user id.UserID, member string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode([]string{string(user), member})
	sum := sha256.Sum256(bytes.TrimRight(buf.Bytes(), "\n"))
	return base64.RawStdEncoding.EncodeToString(sum[:])
}

// memberIdentities returns the LiveKit identities a member may have, or nil if
// the event is not a live membership of the room's call.
func memberIdentities(evt *event.Event, now time.Time) []string {
	if evt.Type.Type != memberEventType.Type || len(evt.Content.VeryRaw) == 0 {
		return nil
	}
	var m struct {
		Application  string `json:"application"`
		CallID       string `json:"call_id"`
		DeviceID     string `json:"device_id"`
		MembershipID string `json:"membershipID"`
		Expires      *int64 `json:"expires"`
		CreatedTS    *int64 `json:"created_ts"`
	}
	if json.Unmarshal(evt.Content.VeryRaw, &m) != nil || m.Application != "m.call" || m.CallID != "" || m.DeviceID == "" {
		return nil
	}
	start := evt.Timestamp
	if m.CreatedTS != nil {
		start = *m.CreatedTS
	}
	expires := defaultExpiry
	if m.Expires != nil {
		expires = time.Duration(*m.Expires) * time.Millisecond
	}
	if now.After(time.UnixMilli(start).Add(expires)) {
		return nil
	}
	plain := membershipID(evt.Sender, m.DeviceID)
	if m.MembershipID == "" {
		m.MembershipID = plain
	}
	return []string{plain, hashedIdentity(evt.Sender, m.MembershipID)}
}

func isUnsupported(err error) bool {
	return errors.Is(err, mautrix.MUnrecognized) || errors.Is(err, mautrix.MNotFound) || isStatus(err, http.StatusNotFound, http.StatusMethodNotAllowed)
}

func isStatus(err error, codes ...int) bool {
	var httpErr mautrix.HTTPError
	if !errors.As(err, &httpErr) {
		return false
	}
	for _, code := range codes {
		if httpErr.IsStatus(code) {
			return true
		}
	}
	return false
}

// discover returns the homeserver's LiveKit transport.
func (c *Client) discover(ctx context.Context, intent *appservice.IntentAPI) (focus, error) {
	if c.authoriser != "" {
		return focus{Type: "livekit", ServiceURL: c.authoriser}, nil
	}
	var resp struct {
		Stable   []focus `json:"transports"`
		Unstable []focus `json:"rtc_transports"`
	}
	_, err := intent.MakeRequest(ctx, http.MethodGet, intent.BuildClientURL("v1", "rtc", "transports"), nil, &resp)
	if err != nil && isUnsupported(err) {
		_, err = intent.MakeRequest(ctx, http.MethodGet, intent.BuildClientURL("unstable", "org.matrix.msc4143", "rtc", "transports"), nil, &resp)
	}
	if err != nil {
		return focus{}, fmt.Errorf("find call transports: %w", scrub(err))
	}
	out := focus{Type: "livekit"}
	for _, t := range append(resp.Stable, resp.Unstable...) {
		if t.Type != "livekit" && t.Type != "m.livekit" {
			continue
		}
		if out.ServiceURL == "" && (out.URL == "" || out.URL == t.URL || t.URL == "") {
			out.ServiceURL = strings.TrimRight(t.ServiceURL, "/")
		}
		if out.URL == "" {
			out.URL = t.URL
		}
	}
	if out.URL == "" && out.ServiceURL == "" {
		return focus{}, errors.New("the homeserver advertises no LiveKit transport")
	}
	return out, nil
}

type sfuToken struct {
	URL string `json:"url"`
	JWT string `json:"jwt"`
}

// token gets a LiveKit token for the ghost from the transport's authoriser.
func (c *Client) token(ctx context.Context, intent *appservice.IntentAPI, room id.RoomID, f focus) (sfuToken, error) {
	if f.ServiceURL == "" {
		return c.tokenFromHomeserver(ctx, intent, room, f)
	}
	tok, status, err := c.tokenFromService(ctx, intent, room, f)
	if status == http.StatusNotFound && f.URL != "" {
		return c.tokenFromHomeserver(ctx, intent, room, f)
	}
	return tok, err
}

func (c *Client) tokenFromService(ctx context.Context, intent *appservice.IntentAPI, room id.RoomID, f focus) (tok sfuToken, status int, err error) {
	openID, err := intent.RequestOpenIDToken(ctx)
	if err != nil {
		return tok, 0, fmt.Errorf("get OpenID token: %w", scrub(err))
	}
	body, err := json.Marshal(map[string]any{"room": room, "openid_token": openID, "device_id": deviceID})
	if err != nil {
		return tok, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.ServiceURL+"/sfu/get", bytes.NewReader(body))
	if err != nil {
		return tok, 0, fmt.Errorf("call authoriser: %w", scrub(err))
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return tok, 0, fmt.Errorf("call authoriser: %w", scrub(err))
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return tok, resp.StatusCode, fmt.Errorf("call authoriser: %w", scrub(err))
	}
	if resp.StatusCode != http.StatusOK {
		return tok, resp.StatusCode, fmt.Errorf("the authoriser returned HTTP %d", resp.StatusCode)
	}
	if json.Unmarshal(data, &tok) != nil || tok.JWT == "" || tok.URL == "" {
		return tok, resp.StatusCode, errors.New("the authoriser returned no token")
	}
	return tok, resp.StatusCode, nil
}

func (c *Client) tokenFromHomeserver(ctx context.Context, intent *appservice.IntentAPI, room id.RoomID, f focus) (tok sfuToken, err error) {
	req := map[string]any{"url": f.URL, "room_id": room, "slot_id": slotID, "member_id": membershipID(intent.UserID, deviceID)}
	_, err = intent.MakeRequest(ctx, http.MethodPost, intent.BuildClientURL("v1", "rtc", "livekit", "get_token"), req, &tok)
	if err != nil && isUnsupported(err) {
		_, err = intent.MakeRequest(ctx, http.MethodPost, intent.BuildClientURL("unstable", "io.element.msc4195", "rtc", "livekit", "get_token"), req, &tok)
	}
	if err != nil {
		return tok, fmt.Errorf("get call token: %w", scrub(err))
	}
	if tok.JWT == "" {
		return tok, errors.New("the homeserver returned no call token")
	}
	tok.URL = f.URL
	return tok, nil
}

// sendMembership publishes the ghost's membership. created is the time of the
// first one, or zero if this is it.
func sendMembership(ctx context.Context, intent *appservice.IntentAPI, room id.RoomID, f focus, created time.Time, callIntent string) (id.EventID, error) {
	f.Alias = string(room)
	content := memberContent{
		Application: "m.call", Scope: "m.room", DeviceID: deviceID,
		MembershipID: membershipID(intent.UserID, deviceID),
		Expires:      memberExpiry.Milliseconds(),
		Intent:       callIntent,
		FocusActive:  focusActive{Type: "livekit", Selection: "multi_sfu"},
		Foci:         []focus{f},
	}
	if !created.IsZero() {
		content.CreatedTS = created.UnixMilli()
		content.Expires += time.Since(created).Milliseconds()
	}
	resp, err := intent.SendStateEvent(ctx, room, memberEventType, memberStateKey(intent.UserID), content)
	if err != nil {
		return "", fmt.Errorf("publish call membership: %w", scrub(err))
	}
	return resp.EventID, nil
}

func clearMembership(ctx context.Context, intent *appservice.IntentAPI, room id.RoomID) error {
	_, err := intent.SendStateEvent(ctx, room, memberEventType, memberStateKey(intent.UserID), struct{}{})
	return scrub(err)
}

// scheduleLeave asks the homeserver to clear the membership after leaveDelay
// unless restarted, so that a crash cannot leave the ghost in the call.
func scheduleLeave(ctx context.Context, intent *appservice.IntentAPI, room id.RoomID) (id.DelayID, error) {
	resp, err := intent.SendStateEvent(ctx, room, memberEventType, memberStateKey(intent.UserID), struct{}{}, mautrix.ReqSendEvent{UnstableDelay: leaveDelay})
	if err != nil {
		return "", scrub(err)
	}
	if resp.UnstableDelayID == "" {
		return "", errors.New("the homeserver ignored the event delay")
	}
	return resp.UnstableDelayID, nil
}

func updateLeave(ctx context.Context, intent *appservice.IntentAPI, delay id.DelayID, action event.DelayAction) error {
	_, err := intent.UpdateDelayedEvent(ctx, &mautrix.ReqUpdateDelayedEvent{DelayID: delay, Action: action})
	return err
}

func sendRing(ctx context.Context, intent *appservice.IntentAPI, room id.RoomID, target id.UserID, member id.EventID, callIntent string) (id.EventID, error) {
	resp, err := intent.SendMessageEvent(ctx, room, notificationEventType, notificationContent{
		SlotID:   slotID,
		Mentions: event.Mentions{UserIDs: []id.UserID{target}},
		Type:     "ring",
		Relates:  relation{Type: "m.reference", EventID: member},
		SenderTS: time.Now().UnixMilli(),
		Lifetime: ringLifetime.Milliseconds(),
		Intent:   callIntent,
	})
	if err != nil {
		return "", fmt.Errorf("ring: %w", scrub(err))
	}
	return resp.EventID, nil
}

// declined reports whether the target declined the ring.
func declined(ctx context.Context, intent *appservice.IntentAPI, room id.RoomID, ring id.EventID, target id.UserID) (bool, error) {
	resp, err := intent.GetRelations(ctx, room, ring, &mautrix.ReqGetRelations{RelationType: "m.reference", Limit: 50})
	if err != nil {
		return false, scrub(err)
	}
	for _, evt := range resp.Chunk {
		if evt.Sender == target && declineEventTypes[evt.Type.Type] {
			return true, nil
		}
	}
	return false, nil
}
