// Package hypermeowdb moves a whatsmeow database onto hypermeow's schema. It is
// a homestacks fork addition; see third_party/HYPERMEOW.md.
//
// Both libraries keep their schema version in whatsmeow_version and agree up to
// v15. Then the numbers mean different things:
//
//	whatsmeow v16  chat_settings.wasa_root_secret_id
//	hypermeow v16  sender key index
//	hypermeow v17  prefix indexes (Postgres only)
//	hypermeow v18  contacts.username
//	hypermeow v19  chat_settings.wasa_root_secret_id
//
// So hypermeow skips its own v16 on a whatsmeow v16 database, and fails at v19
// because the column is already there. That failure leaves the version at 18.
package hypermeowdb

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"go.mau.fi/util/dbutil"
)

const (
	whatsmeowVersion = 16 // the newest whatsmeow schema this package knows
	mergedVersion    = 19 // the first hypermeow version that has everything from whatsmeow v16
	compatVersion    = 8  // both projects' compat version for these upgrades
)

// ErrUnknownSchema means the schema matches neither project's history as this
// package knows it. Nothing was changed.
var ErrUnknownSchema = errors.New("unrecognised whatsmeow schema, not migrating to hypermeow")

// Rollback returns a hypermeow Postgres database to whatsmeow v16. Run it by hand,
// with the bridge stopped, before going back to a whatsmeow build.
//
//go:embed rollback.sql
var Rollback string

// Prepare makes db ready for hypermeow's own upgrades. It must run before them.
// It does nothing on an empty database, on one older than v16, and on one that
// is already hypermeow's.
func Prepare(ctx context.Context, db *dbutil.Database) error {
	if exists, err := db.TableExists(ctx, "whatsmeow_version"); err != nil || !exists {
		return err
	}
	return db.DoTxn(ctx, nil, func(ctx context.Context) error {
		var version int
		if err := db.QueryRow(ctx, "SELECT COALESCE(MAX(version), 0) FROM whatsmeow_version").Scan(&version); err != nil {
			return fmt.Errorf("failed to read whatsmeow schema version: %w", err)
		}
		if version < whatsmeowVersion || version >= mergedVersion {
			return nil
		}
		hasSecretID, err := db.ColumnExists(ctx, "whatsmeow_chat_settings", "wasa_root_secret_id")
		if err != nil {
			return err
		}
		hasUsername, err := db.ColumnExists(ctx, "whatsmeow_contacts", "username")
		if err != nil {
			return err
		}
		if !hasSecretID {
			return nil // hypermeow's own v16-v18, which it can upgrade itself
		}
		// Above v16 the column is only expected after hypermeow's failed v19. A
		// future whatsmeow v17 would also land here and must not be guessed at.
		if version > whatsmeowVersion && !(version == mergedVersion-1 && hasUsername) {
			return fmt.Errorf("%w: v%d", ErrUnknownSchema, version)
		}

		queries := []string{
			"CREATE INDEX IF NOT EXISTS whatsmeow_sender_keys_sender_idx ON whatsmeow_sender_keys (our_jid, sender_id)",
		}
		if db.Dialect == dbutil.Postgres {
			queries = append(queries,
				"CREATE INDEX IF NOT EXISTS whatsmeow_identity_keys_their_pattern_idx ON whatsmeow_identity_keys (our_jid, their_id text_pattern_ops)",
				"CREATE INDEX IF NOT EXISTS whatsmeow_sessions_their_pattern_idx ON whatsmeow_sessions (our_jid, their_id text_pattern_ops)",
				"CREATE INDEX IF NOT EXISTS whatsmeow_sender_keys_sender_pattern_idx ON whatsmeow_sender_keys (our_jid, sender_id text_pattern_ops)",
			)
		}
		if !hasUsername {
			queries = append(queries, "ALTER TABLE whatsmeow_contacts ADD COLUMN username TEXT")
		}
		queries = append(queries, fmt.Sprintf("UPDATE whatsmeow_version SET version=%d, compat=%d", mergedVersion, compatVersion))
		for _, query := range queries {
			if _, err = db.Exec(ctx, query); err != nil {
				return fmt.Errorf("failed to move whatsmeow schema v%d to hypermeow: %w", version, err)
			}
		}
		return nil
	})
}
