package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/id"
)

func TestCallReplyTemplateLimits(t *testing.T) {
	for _, bad := range []string{
		strings.Repeat(`{{printf "%999999d" 1}}`, 8), `{{range 9223372036854775807}}{{end}}`, `{{if .Name}}{{.Unknown}}{{end}}`, `{{.Phone.X}}`, `{{.Phone | html}}`, `{{/* comment */}}`, `{{template "x"}}`, `{{define "x"}}{{end}}`, `{{if .Name}}x{{else}}y{{end}}`, strings.Repeat("é", 1001),
	} {
		if _, err := parseCallReplyTemplate(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	cfg := CallAutoReplyConfig{Message: `{{printf "default %s" .Phone}}`}
	mustCall(t, cfg.postProcess())
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	data := callReplyTemplateData{Phone: "test", Name: strings.Repeat("x", 2049)}
	for _, override := range []string{`private{{range 2}}{{end}}`, `{{.Name}}{{.Name}}`} {
		got, err := cfg.renderReply(&log, override, data)
		mustCall(t, err)
		if got != "default test" || !strings.Contains(logs.String(), `"level":"info"`) || strings.Contains(logs.String(), override) || strings.Contains(logs.String(), "private") {
			t.Fatal("missing or unsafe fallback")
		}
		logs.Reset()
	}
	got, err := cfg.renderReply(&log, `{{if .Name}}Hi {{.Phone}}{{end}}`, data)
	mustCall(t, err)
	if got != "Hi test" {
		t.Fatal(got)
	}
}

func callLinkMatrixConnector(t *testing.T, handler http.HandlerFunc) *matrix.Connector {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	as := appservice.Create()
	as.Registration = &appservice.Registration{AppToken: "token", SenderLocalpart: "bot"}
	as.HomeserverDomain = "test"
	mustCall(t, as.SetHomeserverURL(server.URL))
	log := zerolog.Nop()
	conn := &matrix.Connector{
		AS: as, Bot: as.BotIntent(), Log: &log,
		Config:       &bridgeconfig.Config{},
		SpecCaps:     &mautrix.Capabilities{},
		SpecVersions: &mautrix.RespVersions{},
	}
	return conn
}

func TestCallLinkRoomIgnoresBridgeRoomDefaults(t *testing.T) {
	var body struct {
		Preset   string
		Creation map[string]any             `json:"creation_content"`
		Initial  []struct{ Type string }    `json:"initial_state"`
		Levels   map[string]json.RawMessage `json:"power_level_content_override"`
	}
	conn := callLinkMatrixConnector(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/createRoom") {
			mustCall(t, json.NewDecoder(r.Body).Decode(&body))
		}
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"errcode":"M_UNKNOWN","error":"stop here"}`)
	})
	conn.Config.Encryption.Default = true    // as in production
	conn.Config.Matrix.FederateRooms = false // not production, but a supported setting
	wc := &WhatsAppConnector{Bridge: &bridgev2.Bridge{Bot: conn.BotIntent(), Matrix: conn}}
	wc.Config.CallAutoReply = CallAutoReplyConfig{CallLinkBaseURL: "https://call.example", GuestHomeserverURL: "https://guests.example"}
	wa := &WhatsAppClient{Main: wc}
	if _, _, err := wa.createCallRoom(t.Context(), "WhatsApp call from x"); err == nil {
		t.Fatal("expected the fake homeserver's error")
	}
	var types []string
	for _, evt := range body.Initial {
		types = append(types, evt.Type)
	}
	t.Logf("initial_state=%v creation_content=%v power_level_override_keys=%d", types, body.Creation, len(body.Levels))
	if body.Preset != "public_chat" || len(types) == 0 || strings.Contains(strings.Join(types, ","), "m.room.encryption") {
		t.Fatal("invalid public call room state")
	}
	if fed, ok := body.Creation["m.federate"]; !ok || fed != true {
		t.Fatal("call room must federate")
	}
}

func callLinkStateStore(t *testing.T) *callStateStore {
	t.Helper()
	raw, err := dbutil.NewWithDialect("file:"+filepath.Join(t.TempDir(), "state.db")+"?_txlock=immediate", "sqlite3-fk-wal")
	mustCall(t, err)
	t.Cleanup(func() { raw.Close() })
	db := raw.Child(callStateVersionTable, callStateUpgrades, nil)
	mustCall(t, db.Upgrade(t.Context()))
	return &callStateStore{db: db, bridgeID: "wa"}
}

func TestCallRoomCleanupRetries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stateCode int
		leaveCode int
	}{
		{"bot leave fails with 500", 200, 500},
		{"state listing rate limited", 429, 200},
		{"expired access token", 401, 200},
		{"bot no longer in room", 403, 200},
		{"room missing", 404, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var left atomic.Int32
			var recoverServer atomic.Bool
			conn := callLinkMatrixConnector(t, func(w http.ResponseWriter, r *http.Request) {

				switch {
				case strings.HasSuffix(r.URL.Path, "/state"):
					if !recoverServer.Load() && tc.stateCode != 200 {
						w.WriteHeader(tc.stateCode)
						fmt.Fprint(w, `{"errcode":"M_LIMIT_EXCEEDED","error":"slow down"}`)
						return
					}
					fmt.Fprint(w, `[{"type":"m.room.member","state_key":"@owner:test","content":{"membership":"join"}}]`)
				case strings.HasSuffix(r.URL.Path, "/kick"):
					var req mautrix.ReqKickUser
					if json.NewDecoder(r.Body).Decode(&req) != nil || req.UserID != "@owner:test" || r.URL.Query().Get("user_id") == "@owner:test" {
						t.Error("wrong moderator or target")
					}
					fmt.Fprint(w, `{}`)
				case strings.HasSuffix(r.URL.Path, "/leave"):
					if !recoverServer.Load() && tc.leaveCode != 200 {
						w.WriteHeader(tc.leaveCode)
						fmt.Fprint(w, `{"errcode":"M_UNKNOWN","error":"database is on fire"}`)
						return
					}
					left.Add(1)
					fmt.Fprint(w, `{}`)
				default:
					fmt.Fprint(w, `{}`)
				}
			})
			conn.Bot.IgnoreRateLimit = true // do not sleep in the test
			store := callLinkStateStore(t)
			prev := callStore
			callStore = store
			t.Cleanup(func() { callStore = prev })
			log := zerolog.Nop()
			wc := &WhatsAppConnector{Bridge: &bridgev2.Bridge{Bot: conn.BotIntent(), Matrix: conn, Log: log, BackgroundCtx: t.Context()}}
			wc.Config.CallBridge.CleanupRetryInterval = 10 * time.Millisecond
			rec := callRoomRecord{RoomID: id.RoomID("!stuck-" + fmt.Sprint(tc.stateCode) + ":test"), LoginID: "l", ExpiresAt: time.Now().Add(-time.Minute)}
			mustCall(t, store.insertRoom(t.Context(), rec))

			wc.cleanupCallRoom(t.Context(), rec.RoomID, "@owner:test")

			rooms, err := store.loadRooms(t.Context())
			mustCall(t, err)
			t.Logf("bot left=%d, records left for retry=%d", left.Load(), len(rooms))
			if tc.stateCode == 403 || tc.stateCode == 404 {
				if len(rooms) != 0 {
					t.Fatal("kept permanently inaccessible room")
				}
				return
			}
			if left.Load() != 0 || len(rooms) != 1 {
				t.Fatal("failed attempt lost room")
			}
			recoverServer.Store(true)
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				rooms, err = store.loadRooms(t.Context())
				mustCall(t, err)
				if len(rooms) == 0 && left.Load() == 1 {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			t.Fatal("cleanup did not retry")
		})
	}
}

func TestCallRoomExpiryDuringCall(t *testing.T) {
	for _, typ := range callRoomMemberEvents {
		t.Run(typ, func(t *testing.T) {
			var removals atomic.Int32
			conn := callLinkMatrixConnector(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/state") {
					fmt.Fprintf(w, `[{"type":%q,"state_key":"device","origin_server_ts":%d,"content":{"application":"m.call","device_id":"D","expires":60000}}]`, typ, time.Now().UnixMilli())
				} else {
					removals.Add(1)
					fmt.Fprint(w, `{}`)
				}
			})
			store := callLinkStateStore(t)
			prev := callStore
			callStore = store
			t.Cleanup(func() { callStore = prev })
			wc := &WhatsAppConnector{Bridge: &bridgev2.Bridge{Bot: conn.BotIntent(), BackgroundCtx: t.Context(), Log: zerolog.Nop()}}
			rec := callRoomRecord{RoomID: "!live:test", LoginID: "l", ExpiresAt: time.Now().Add(-time.Minute)}
			mustCall(t, store.insertRoom(t.Context(), rec))
			wc.cleanupCallRoom(t.Context(), rec.RoomID, "@owner:test")
			rooms, err := store.loadRooms(t.Context())
			mustCall(t, err)
			if len(rooms) != 1 || time.Until(rooms[0].ExpiresAt) < 9*time.Minute || rooms[0].LoginID != "l" || removals.Load() != 0 {
				t.Fatal("live room was not extended")
			}
			cancel, ok := callRoomTimers.LoadAndDelete(rec.RoomID)
			if !ok {
				t.Fatal("missing timer")
			}
			cancel.(context.CancelFunc)()
		})
	}
	now := time.Now()
	if liveCallMember(nil, now.UnixMilli(), now) || liveCallMember(map[string]any{"expires": float64(1000)}, now.Add(-time.Minute).UnixMilli(), now) {
		t.Fatal("cleared or expired state treated as live")
	}
}

func TestCooldownSerializesRedials(t *testing.T) {
	tr := newCallReplyTracker()
	key := callerKey{LoginID: "login", Caller: "15550000001@s.whatsapp.net"}
	now := time.Now()
	var wg sync.WaitGroup
	var texts atomic.Int32
	var ready sync.WaitGroup
	ready.Add(2)
	for _, callID := range []string{"call-1", "call-2"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !tr.markCall(now, key.LoginID, callID) {
				return
			}
			ready.Done()
			unlock := tr.lockCaller(t.Context(), key)
			defer unlock()
			cooling := tr.inCooldown(now, key, 10*time.Minute)
			ready.Wait()
			if !cooling {
				texts.Add(1)
				tr.recordReply(now, key, 10*time.Minute, callRoomRef{})
			}
		}()
	}

	wg.Wait()
	t.Logf("texts sent to one caller within the cooldown: %d", texts.Load())
	if texts.Load() != 1 {
		t.Fatal("expected one text")
	}
}

func TestCallReplyDeclineNotice(t *testing.T) {
	for result, want := range map[declineResult]string{declineSucceeded: "Declined incoming", declineFailed: "Failed to decline incoming", declineUnknown: "Incoming WhatsApp"} {
		msg, err := convertCallReplyNotice(t.Context(), nil, nil, callReplyNotice{Decline: result})
		mustCall(t, err)
		content := msg.Parts[0].Content
		if !strings.HasPrefix(content.Body, want) || !strings.HasPrefix(content.FormattedBody, want) {
			t.Fatal(content.Body)
		}
	}
}
