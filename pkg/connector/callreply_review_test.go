package connector

// Review tests: each one demonstrates a finding and PASSES while the issue is
// present (the assertion documents the faulty behaviour). Run with
//
//	go test -race -tags goolm ./pkg/connector/ -run TestReview -v

import (
	"encoding/json"
	"fmt"
	"io"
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

// A `!wa call-reply set` template is executed once at set time (and again on
// every call) with no limit on output size or run time.
func TestReviewCallReplyTemplateAmplification(t *testing.T) {
	// 22 bytes of template -> 1 MB of output. A Matrix event holds ~2900 of these.
	const one = `{{printf "%999999d" 1}}`
	tmpl, err := parseCallReplyTemplate(strings.Repeat(one, 8))
	if err != nil {
		t.Fatalf("template rejected (issue fixed?): %v", err)
	}
	out, err := renderCallReply(tmpl, callReplyTemplateData{})
	if err != nil {
		t.Fatal(err)
	}
	perEvent := 60000 / len(one)
	t.Logf("%d-byte template rendered %d bytes; a 60 kB command would render ~%d MB",
		8*len(one), len(out), perEvent*len(out)/8>>20)
	if len(out) < 6*999999 { // TrimSpace eats the first run of padding
		t.Fatalf("expected amplification, got %d bytes", len(out))
	}

	// Range over an integer (Go 1.24+) spins without output. Time a bounded
	// count and extrapolate; the real attack uses 9223372036854775807.
	start := time.Now()
	_, err = parseCallReplyTemplate(`{{range 2000000}}{{end}}`)
	if err != nil {
		t.Fatalf("range-over-int rejected (issue fixed?): %v", err)
	}
	took := time.Since(start)
	t.Logf("{{range 2000000}}{{end}} took %s inside parseCallReplyTemplate; {{range 9223372036854775807}}{{end}} never returns and cannot be cancelled", took)
}

func reviewMatrixConnector(t *testing.T, handler http.HandlerFunc) *matrix.Connector {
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

// createCallRoom goes through ASIntent.CreateRoom, which rewrites the request
// from bridge config: with encryption.default the "deliberately unencrypted"
// public call room is created encrypted, and with matrix.federate_rooms false
// it is created unfederated, so no guest can ever join it.
func TestReviewCallLinkRoomInheritsBridgeRoomDefaults(t *testing.T) {
	var body struct {
		Creation map[string]any             `json:"creation_content"`
		Initial  []struct{ Type string }    `json:"initial_state"`
		Levels   map[string]json.RawMessage `json:"power_level_content_override"`
	}
	conn := reviewMatrixConnector(t, func(w http.ResponseWriter, r *http.Request) {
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
	if !strings.Contains(strings.Join(types, ","), "m.room.encryption") {
		t.Fatal("call room was not encrypted (issue fixed?)")
	}
	if fed, ok := body.Creation["m.federate"]; !ok || fed != false {
		t.Fatal("call room was federated (issue fixed?)")
	}
}

func reviewCallStateStore(t *testing.T) *callStateStore {
	t.Helper()
	raw, err := dbutil.NewWithDialect("file:"+filepath.Join(t.TempDir(), "state.db")+"?_txlock=immediate", "sqlite3-fk-wal")
	mustCall(t, err)
	t.Cleanup(func() { raw.Close() })
	db := raw.Child(callStateVersionTable, callStateUpgrades, nil)
	mustCall(t, db.Upgrade(t.Context()))
	return &callStateStore{db: db, bridgeID: "wa"}
}

// Bot.DeleteRoom only reports a failed member listing. When the bot's own
// leave fails (or the homeserver answers 429/4xx to the listing) the record is
// dropped, although the comment promises a retry at the next startup.
func TestReviewCallRoomForgottenWhenLeaveFails(t *testing.T) {
	for _, tc := range []struct {
		name        string
		membersCode int
		leaveCode   int
	}{
		{"bot leave fails with 500", 200, 500},
		{"member listing rate limited", 429, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var left atomic.Int32
			conn := reviewMatrixConnector(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				switch {
				case strings.HasSuffix(r.URL.Path, "/joined_members"):
					if tc.membersCode != 200 {
						w.WriteHeader(tc.membersCode)
						fmt.Fprint(w, `{"errcode":"M_LIMIT_EXCEEDED","error":"slow down"}`)
						return
					}
					fmt.Fprint(w, `{"joined":{"@bot:test":{}}}`)
				case strings.HasSuffix(r.URL.Path, "/leave"):
					if tc.leaveCode != 200 {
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
			store := reviewCallStateStore(t)
			prev := callStore
			callStore = store
			t.Cleanup(func() { callStore = prev })
			log := zerolog.Nop()
			wc := &WhatsAppConnector{Bridge: &bridgev2.Bridge{Bot: conn.BotIntent(), Matrix: conn, Log: log, BackgroundCtx: t.Context()}}
			rec := callRoomRecord{RoomID: id.RoomID("!stuck-" + fmt.Sprint(tc.membersCode) + ":test"), LoginID: "l", ExpiresAt: time.Now().Add(-time.Minute)}
			mustCall(t, store.insertRoom(t.Context(), rec))

			wc.cleanupCallRoom(t.Context(), rec.RoomID, "")

			rooms, err := store.loadRooms(t.Context())
			mustCall(t, err)
			t.Logf("bot left=%d, records left for retry=%d", left.Load(), len(rooms))
			if left.Load() != 0 {
				t.Fatal("bot left the room, nothing to demonstrate")
			}
			if len(rooms) != 0 {
				t.Fatal("record kept for retry (issue fixed?)")
			}
		})
	}
}

// Two different calls from one caller that overlap (redial right after the
// decline) both see "not cooling", because the cooldown is checked before the
// room is made and the text sent, and only recorded afterwards.
func TestReviewCooldownCheckThenActAllowsDoubleText(t *testing.T) {
	tr := newCallReplyTracker()
	key := callerKey{LoginID: "login", Caller: "15550000001@s.whatsapp.net"}
	now := time.Now()
	var wg sync.WaitGroup
	var texts atomic.Int32
	gate := make(chan struct{})
	for _, callID := range []string{"call-1", "call-2"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !tr.markCall(now, key.LoginID, callID) {
				return
			}
			cooling := tr.inCooldown(now, key, 10*time.Minute) // callreply.go:320
			<-gate                                             // createTrackedCallRoom + SendMessage happen here
			if !cooling {
				texts.Add(1)
				tr.recordReply(now, key, 10*time.Minute, callRoomRef{}) // callreply.go:377
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(gate)
	wg.Wait()
	t.Logf("texts sent to one caller within the cooldown: %d", texts.Load())
	if texts.Load() != 2 {
		t.Fatal("only one text (issue fixed?)")
	}
}
