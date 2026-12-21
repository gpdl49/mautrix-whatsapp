package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

func TestCallBridgeConfig(t *testing.T) {
	var cfg Config
	mustCall(t, yaml.Unmarshal([]byte(ExampleConfig), &cfg))
	if cfg.CallBridge.Enabled || cfg.CallBridge.RingTimeout != 45*time.Second || cfg.CallBridge.CleanupRetryInterval != 10*time.Minute {
		t.Fatalf("wrong defaults %+v", cfg.CallBridge)
	}
	mustCall(t, yaml.Unmarshal([]byte("call_bridge:\n    enabled: true\n    authoriser_url: https://auth.example.org\n    ring_timeout: 30s\n    cleanup_retry_interval: 1s"), &cfg))
	if !cfg.CallBridge.Enabled || cfg.CallBridge.AuthoriserURL != "https://auth.example.org" || cfg.CallBridge.RingTimeout != 30*time.Second || cfg.CallBridge.CleanupRetryInterval != time.Second {
		t.Fatal(cfg.CallBridge)
	}
	if err := yaml.Unmarshal([]byte("call_bridge:\n    ring_timeout: -1s"), &cfg); err == nil {
		t.Fatal("invalid timeout")
	}
}

func TestCallBridgeOptInAndAutoReply(t *testing.T) {
	ctx := t.Context()
	s := testCallStore(t)
	login := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "one", Metadata: &waid.UserLoginMetadata{}}}
	wc := &WhatsAppConnector{Bridge: &bridgev2.Bridge{BackgroundCtx: ctx}, callDB: s}
	wc.Config.CallAutoReply = CallAutoReplyConfig{Enabled: true, Message: "original"}
	wa := &WhatsAppClient{UserLogin: login, Main: wc, Client: &whatsmeow.Client{}}
	f := &fakeCalls{}
	var constructed int
	factories := callFactories{
		whatsapp: func(*whatsmeow.Client, zerolog.Logger) callmedia.WhatsAppCalls { constructed++; return f },
		matrix:   func(*WhatsAppConnector, zerolog.Logger) callmedia.MatrixCalls { return f },
	}
	wc.Config.CallBridge.Enabled = true
	wa.connectCalls(ctx, factories)
	if constructed != 0 || f.incoming != nil || wa.calls.active.Load() != nil {
		t.Fatal("gate opted login in")
	}
	replies := make(chan string, 4)
	reply := func(_ context.Context, meta types.BasicCallMeta, media, message string) {
		replies <- meta.CallID + media + message
	}
	meta := types.BasicCallMeta{Timestamp: time.Now(), CallID: time.Now().String()}
	wa.routeCallReply(&events.CallOfferNotice{BasicCallMeta: meta, Media: "video"}, reply)
	wa.routeCallReply(&events.CallOffer{BasicCallMeta: meta}, reply)
	if receiveCall(t, replies) != meta.CallID+"videooriginal" {
		t.Fatal("lost auto-reply")
	}
	mustCall(t, s.opt(ctx, login.ID, true))
	wc.Config.CallBridge.Enabled = false
	wa.disconnectCalls()
	wa.connectCalls(ctx, factories)
	if constructed != 0 || f.incoming != nil {
		t.Fatal("disabled gate attached a previously opted-in login")
	}
	wc.Config.CallBridge.Enabled = true
	wa.connectCalls(ctx, factories)
	if constructed != 1 || f.incoming == nil || wa.calls.active.Load() == nil {
		t.Fatal("missing incoming hook")
	}
	meta.CallID += "-active"
	wa.routeCallReply(&events.CallOffer{BasicCallMeta: meta}, reply)
	wa.routeCallReply(&events.CallOfferNotice{BasicCallMeta: meta}, reply)
	// If the legacy path ran it already marked this ID synchronously.
	if !callReplies.markCall(time.Now(), "one", meta.CallID) {
		t.Fatal("auto-declined active login")
	}
	mustCall(t, wa.setCalls(ctx, false))
	if f.closed.Load() != 1 || wa.calls.active.Load() != nil {
		t.Fatal("off did not detach")
	}
	meta.CallID += "-off"
	wa.routeCallReply(&events.CallOffer{BasicCallMeta: meta}, reply)
	if receiveCall(t, replies) != meta.CallID+"original" {
		t.Fatal("auto-reply not restored")
	}
}

func TestCallBridgeRecovery(t *testing.T) {
	ctx := t.Context()
	s := testCallStore(t)
	f := testCalls(t, s, "one")
	mustCall(t, s.track(ctx, "one", "old", []byte("old")))
	_, err := s.db.Exec(ctx, "UPDATE homestacks_call_bridge_wa SET created_at=0")
	mustCall(t, err)
	mustCall(t, s.track(ctx, "one", "recent", []byte("recent")))
	f.r.stale, err = s.pending(ctx, "one")
	mustCall(t, err)
	mustCall(t, s.track(ctx, "one", "live", []byte("live")))
	f.r.connected()
	f.r.connected()
	f.r.workers.Wait()
	if len(f.stale) != 1 || <-f.stale != "recent" {
		t.Fatal("ended incorrect call")
	}
	pending, err := s.pending(ctx, "one")
	mustCall(t, err)
	if len(pending) != 1 || pending[0].id != "live" {
		t.Fatal("unexpected recovery records")
	}
	room := callmedia.RingRequest{RoomID: "!room:test", ParticipantMXID: "@ghost:test", TargetMXID: "@user:test"}
	mustCall(t, s.addRoom(ctx, room))
	mustCall(t, s.opt(ctx, "one", false))
	pending, err = s.pending(ctx, "one")
	mustCall(t, err)
	if len(pending) != 0 {
		t.Fatal("opt out left recovery data")
	}
	rooms, err := s.rooms(ctx)
	mustCall(t, err)
	if len(rooms) != 1 || rooms[0] != room {
		t.Fatal("opt out lost stale room")
	}
	mustCall(t, s.dropRoom(ctx, room.RoomID))
	mustCall(t, s.opt(ctx, "one", true))
	_, err = s.db.Exec(ctx, "DELETE FROM user_login WHERE id='one'")
	mustCall(t, err)
	on, err := s.optedIn(ctx, "one")
	mustCall(t, err)
	if on {
		t.Fatal("recycled login still opted in")
	}
}

func TestCallBridgeEncryptedFallback(t *testing.T) {
	f := testCalls(t, testCallStore(t), "one")
	var logs bytes.Buffer
	f.r.log = zerolog.New(&logs)
	open := f.r.open
	f.r.open = func(ctx context.Context, peer string) (callmedia.RingRequest, error) {
		req, err := open(ctx, peer)
		if err != nil {
			return req, err
		}
		state := mautrix.RoomStateMap{event.StateEncryption: {"": &event.Event{}}}
		return req, checkBridgeRoom(state, "@bot", "@ghost", "@owner")
	}
	f.r.start("peer", f.wa)
	f.checkFinished(t)
	if len(f.rings) != 0 || f.wa.accepted.Load() != 0 || f.fallback.Load() != 1 || f.wa.cancelled.Load() != 1 || !strings.Contains(logs.String(), `"level":"error"`) || !strings.Contains(logs.String(), "encrypted") {
		t.Fatal("incorrect encrypted-room fallback", logs.String())
	}
}

func TestCallBridgeRoomVersions(t *testing.T) {
	for _, version := range []string{"11", "12"} {
		t.Run(version, func(t *testing.T) {
			// Model the preset on each server version. v11 starts with an
			// explicit creator grant. v12 rejects any creator entry in users.
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Preset, Visibility, Name string
					Creation                 map[string]bool         `json:"creation_content"`
					Initial                  []struct{ Type string } `json:"initial_state"`
					Levels                   struct {
						Users  map[string]int
						Events map[string]int
						Invite int
					} `json:"power_level_content_override"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					return
				}
				fed, set := req.Creation["m.federate"]
				if !set || fed || req.Preset != "private_chat" || req.Visibility != "private" || req.Name != "Contact" || req.Levels.Invite != 100 || len(req.Initial) != 1 || req.Initial[0].Type != "m.room.history_visibility" {
					t.Errorf("invalid room %+v", req)
				}
				if version == "11" && req.Levels.Users != nil {
					t.Error("overrode v11 default creator grant")
				}
				if _, ok := req.Levels.Users["@bot:test"]; version == "12" && ok {
					t.Error("v12 creator present")
				}
				for _, typ := range []string{"m.rtc.member", "org.matrix.msc3401.call.member"} {
					if level, ok := req.Levels.Events[typ]; !ok || level != 0 {
						t.Error("missing call membership grant", typ)
					}
				}
				fmt.Fprint(w, `{"room_id":"!room:test"}`)
			}))
			defer server.Close()
			bot, err := mautrix.NewClient(server.URL, "@bot:test", "")
			mustCall(t, err)
			_, err = bot.CreateRoom(t.Context(), bridgeRoomRequest("Contact"))
			mustCall(t, err)
		})
	}
}

func TestCallBridgeRoomCleanup(t *testing.T) {
	ctx := t.Context()
	var kicks, redactions, leaves atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/state"):
			fmt.Fprint(w, `[
			 {"type":"m.room.join_rules","state_key":"","content":{"join_rule":"invite"}},
			 {"type":"m.room.member","state_key":"@user:test","content":{"membership":"join"}},
			 {"type":"m.room.member","state_key":"@bot:test","content":{"membership":"join"}},
			 {"type":"m.room.member","state_key":"@ghost:test","content":{"membership":"join"}},
			 {"type":"m.rtc.member","state_key":"key","event_id":"$a","content":{"rtc":true}},
			 {"type":"org.matrix.msc3401.call.member","state_key":"key2","event_id":"$b","content":{"rtc":true}}
			]`)
			return
		case strings.Contains(r.URL.Path, "/redact/"):
			redactions.Add(1)
		case strings.HasSuffix(r.URL.Path, "/kick"):
			kicks.Add(1)
		case strings.HasSuffix(r.URL.Path, "/leave"):
			if kicks.Load() != 2 || redactions.Load() != 2 {
				t.Error("bot left too early")
			}
			leaves.Add(1)
		default:
			t.Error(r.URL.Path)
		}
		fmt.Fprint(w, "{}")
	}))
	defer server.Close()
	bot, err := mautrix.NewClient(server.URL, "@bot:test", "")
	mustCall(t, err)
	state, err := bot.State(ctx, "!room:test")
	mustCall(t, err)
	mustCall(t, checkBridgeRoom(state, bot.UserID, "@ghost:test", "@user:test"))
	if checkBridgeRoom(state, bot.UserID, "@ghost:test", "@wrong:test") == nil {
		t.Fatal("wrong members accepted")
	}
	mustCall(t, emptyBridgeRoom(ctx, bot, "!room:test"))
	if leaves.Load() != 1 {
		t.Fatal("bot did not leave")
	}
	n := 0
	retryRoomCleanup(ctx, time.Millisecond, func(context.Context) error {
		n++
		if n == 1 {
			return errors.New("temporary")
		}
		return nil
	})
	if n != 2 {
		t.Fatal("missed retry")
	}
}
