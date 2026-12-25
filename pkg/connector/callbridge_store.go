package connector

import (
	"context"
	"time"

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

const callBridgeVersion = "homestacks_call_bridge_version"
const staleCallLimit = 4 * time.Hour

// Login deletion revokes opt-in. Turning off a login drops its stale WA
// records too. Rooms deliberately survive both until cleanup succeeds.
var callBridgeUpgrades = dbutil.BuildUpgradeTable().
	WithRaw(0, 1, 0, "Add homestacks bridged calls", dbutil.TxnModeOn, func(ctx context.Context, db *dbutil.Database) error {
		for _, q := range []string{
			`CREATE TABLE homestacks_call_bridge_login (
				bridge_id TEXT NOT NULL, login_id TEXT NOT NULL,
				PRIMARY KEY (bridge_id, login_id),
				FOREIGN KEY (bridge_id, login_id) REFERENCES user_login (bridge_id, id) ON DELETE CASCADE
			)`,
			`CREATE TABLE homestacks_call_bridge_wa (
				bridge_id TEXT NOT NULL, login_id TEXT NOT NULL, call_id TEXT NOT NULL,
				created_at BIGINT NOT NULL, recovery BYTEA NOT NULL,
				PRIMARY KEY (bridge_id, call_id),
				FOREIGN KEY (bridge_id, login_id) REFERENCES homestacks_call_bridge_login (bridge_id, login_id) ON DELETE CASCADE
			)`,
			`CREATE TABLE homestacks_call_bridge_room (
				bridge_id TEXT NOT NULL, room_id TEXT NOT NULL, ghost TEXT NOT NULL, target TEXT NOT NULL,
				PRIMARY KEY (bridge_id, room_id)
			)`,
		} {
			if _, err := db.Exec(ctx, q); err != nil {
				return err
			}
		}
		return nil
	}).Finish()

type callBridgeStore struct {
	db     *dbutil.Database
	bridge networkid.BridgeID
}

func (wc *WhatsAppConnector) startCallBridge(ctx context.Context) error {
	db := wc.Bridge.DB.Child(callBridgeVersion, callBridgeUpgrades, dbutil.ZeroLogger(wc.Bridge.Log))
	if err := db.Upgrade(ctx); err != nil {
		return err
	}
	s := &callBridgeStore{db, wc.Bridge.ID}
	wc.callDB = s
	if err := wc.startGroupCalls(ctx); err != nil {
		return err
	}
	if wc.Bridge.Background {
		return nil
	}
	// Snapshot before accepting calls. Never sweep rooms from this run.
	rooms, err := s.rooms(ctx)
	if err != nil {
		return err
	}
	if _, err = db.Exec(ctx, `DELETE FROM homestacks_call_bridge_wa WHERE bridge_id=$1 AND (created_at<$2 OR $3)`,
		s.bridge, time.Now().Add(-staleCallLimit).UnixMilli(), !wc.Config.CallBridge.Enabled); err != nil {
		return err
	}
	go func() {
		for _, req := range rooms {
			if wc.Bridge.BackgroundCtx.Err() != nil {
				return
			}
			ctx, cancel := context.WithTimeout(wc.Bridge.BackgroundCtx, cleanupTimeout)
			err := wc.removeBridgeRoom(ctx, req)
			cancel()
			if err != nil {
				wc.Bridge.Log.Warn().Msg("Stale call room cleanup failed, keeping for next startup")
			}
		}
	}()
	return nil
}

func (s *callBridgeStore) optedIn(ctx context.Context, login networkid.UserLoginID) (bool, error) {
	var enabled bool
	err := s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM homestacks_call_bridge_login WHERE bridge_id=$1 AND login_id=$2)`, s.bridge, login).Scan(&enabled)
	return enabled, err
}

func (s *callBridgeStore) opt(ctx context.Context, login networkid.UserLoginID, on bool) error {
	q := `DELETE FROM homestacks_call_bridge_login WHERE bridge_id=$1 AND login_id=$2`
	if on {
		q = `INSERT INTO homestacks_call_bridge_login (bridge_id, login_id) VALUES ($1,$2) ON CONFLICT DO NOTHING`
	}
	_, err := s.db.Exec(ctx, q, s.bridge, login)
	return err
}

func (s *callBridgeStore) track(ctx context.Context, login networkid.UserLoginID, key string, data []byte) error {
	_, err := s.db.Exec(ctx, `INSERT INTO homestacks_call_bridge_wa (bridge_id, login_id, call_id, created_at, recovery) VALUES ($1,$2,$3,$4,$5)`, s.bridge, login, key, time.Now().UnixMilli(), data)
	return err
}

func (s *callBridgeStore) forget(ctx context.Context, key string) error {
	_, err := s.db.Exec(ctx, `DELETE FROM homestacks_call_bridge_wa WHERE bridge_id=$1 AND call_id=$2`, s.bridge, key)
	return err
}

type staleCall struct {
	id      string
	created int64
	data    []byte
}

func (s *callBridgeStore) pending(ctx context.Context, login networkid.UserLoginID) ([]staleCall, error) {
	rows, err := s.db.Query(ctx, `SELECT call_id, created_at, recovery FROM homestacks_call_bridge_wa WHERE bridge_id=$1 AND login_id=$2`, s.bridge, login)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var calls []staleCall
	for rows.Next() {
		var c staleCall
		if err = rows.Scan(&c.id, &c.created, &c.data); err != nil {
			return nil, err
		}
		calls = append(calls, c)
	}
	return calls, rows.Err()
}

// Only consume the pre-hook snapshot. A second Connected event must never
// mistake an in-flight call for a stale one.
func (r *callBridgeRun) connected() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconnected()
	r.retryStaleLocked()
}

// retryStaleLocked ends the WhatsApp side of stale calls and drops their rows.
// Called with r.mu held. Failures are retried on the next connection, or
// after staleRetryInterval if the connection is up.
func (r *callBridgeRun) retryStaleLocked() {
	if r.ctx.Err() != nil || len(r.stale) == 0 {
		return
	}
	calls := r.stale
	r.stale = nil
	r.workers.Go(func() {
		for _, c := range calls {
			ctx, cancel := context.WithTimeout(r.ctx, cleanupTimeout)
			var err error
			if time.Since(time.UnixMilli(c.created)) < staleCallLimit {
				err = r.wa.EndStale(ctx, c.data)
			}
			if err == nil {
				err = r.store.forget(ctx, c.id)
			}
			cancel()
			if err != nil {
				r.log.Warn().Str("call_id", c.id).Msg("Stale call cleanup failed, will retry")
				r.mu.Lock()
				r.stale = append(r.stale, c)
				r.scheduleStaleRetryLocked()
				r.mu.Unlock()
			}
		}
	})
}

// scheduleStaleRetryLocked retries the stale calls once after
// staleRetryInterval. Called with r.mu held.
func (r *callBridgeRun) scheduleStaleRetryLocked() {
	if r.ctx.Err() != nil || r.retrying {
		return
	}
	r.retrying = true
	r.workers.Go(func() {
		t := time.NewTimer(staleRetryInterval)
		defer t.Stop()
		select {
		case <-r.ctx.Done():
			return
		case <-t.C:
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.retrying = false
		if r.loggedIn == nil || r.loggedIn() {
			r.retryStaleLocked()
		} else {
			r.scheduleStaleRetryLocked()
		}
	})
}

// retryCleanup keeps retrying a WhatsApp terminate that failed at the end of a
// call, instead of leaving the recovery row until the next attach.
func (c *bridgedCall) retryCleanup() {
	var data []byte
	switch {
	case c.out != nil:
		data = c.out.RecoveryData()
	case c.offer != nil:
		data = c.offer.RecoveryData()
	default:
		return
	}
	created := c.tracked
	if created.IsZero() {
		created = time.Now()
	}
	r := c.run
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stale = append(r.stale, staleCall{id: c.id, created: created.UnixMilli(), data: data})
	r.scheduleStaleRetryLocked()
}

func (s *callBridgeStore) addRoom(ctx context.Context, req callmedia.RingRequest) error {
	_, err := s.db.Exec(ctx, `INSERT INTO homestacks_call_bridge_room (bridge_id, room_id, ghost, target) VALUES ($1,$2,$3,$4)`, s.bridge, req.RoomID, req.ParticipantMXID, req.TargetMXID)
	return err
}

func (s *callBridgeStore) dropRoom(ctx context.Context, room string) error {
	_, err := s.db.Exec(ctx, `DELETE FROM homestacks_call_bridge_room WHERE bridge_id=$1 AND room_id=$2`, s.bridge, room)
	return err
}

func (s *callBridgeStore) rooms(ctx context.Context) ([]callmedia.RingRequest, error) {
	rows, err := s.db.Query(ctx, `SELECT room_id, ghost, target FROM homestacks_call_bridge_room WHERE bridge_id=$1`, s.bridge)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var rooms []callmedia.RingRequest
	for rows.Next() {
		var req callmedia.RingRequest
		if err = rows.Scan(&req.RoomID, &req.ParticipantMXID, &req.TargetMXID); err != nil {
			return nil, err
		}
		rooms = append(rooms, req)
	}
	return rooms, rows.Err()
}
