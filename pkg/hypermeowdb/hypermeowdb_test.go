package hypermeowdb_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/store/sqlstore/upgrades"

	"go.mau.fi/mautrix-whatsapp/pkg/hypermeowdb"
)

// These run on SQLite. third_party/hypermeow-check covers Postgres and real data.

const whatsmeowV16 = `
	DROP INDEX IF EXISTS whatsmeow_sender_keys_sender_idx;
	ALTER TABLE whatsmeow_contacts DROP COLUMN username;
	UPDATE whatsmeow_version SET version=16, compat=8;
`

func open(t *testing.T) (*dbutil.Database, *sqlstore.Container) {
	raw, err := sql.Open("sqlite3", "file:"+filepath.Join(t.TempDir(), "test.db")+"?_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	db, err := dbutil.NewWithDB(raw, "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	return db, sqlstore.NewWithWrappedDB(db.Child("whatsmeow_version", upgrades.Table, dbutil.NoopLogger), nil)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func version(t *testing.T, db *dbutil.Database) (v int) {
	t.Helper()
	must(t, db.QueryRow(context.Background(), "SELECT version FROM whatsmeow_version").Scan(&v))
	return
}

func TestPrepareEmptyAndCurrent(t *testing.T) {
	ctx := context.Background()
	db, container := open(t)
	must(t, hypermeowdb.Prepare(ctx, db))
	must(t, container.Upgrade(ctx))
	before := version(t, db)
	must(t, hypermeowdb.Prepare(ctx, db))
	if after := version(t, db); after != before {
		t.Fatalf("Prepare changed a current database from v%d to v%d", before, after)
	}
}

func TestPrepareWhatsmeowV16(t *testing.T) {
	ctx := context.Background()
	db, container := open(t)
	must(t, container.Upgrade(ctx))
	_, err := db.Exec(ctx, whatsmeowV16)
	must(t, err)
	must(t, hypermeowdb.Prepare(ctx, db))
	if v := version(t, db); v != 19 {
		t.Fatalf("version = %d, want 19", v)
	}
	if ok, err := db.ColumnExists(ctx, "whatsmeow_contacts", "username"); err != nil || !ok {
		t.Fatalf("username column: %t, %v", ok, err)
	}
}

func TestPrepareRefusesUnknownSchema(t *testing.T) {
	ctx := context.Background()
	db, container := open(t)
	must(t, container.Upgrade(ctx))
	_, err := db.Exec(ctx, whatsmeowV16+"UPDATE whatsmeow_version SET version=17;")
	must(t, err)
	if err = hypermeowdb.Prepare(ctx, db); !errors.Is(err, hypermeowdb.ErrUnknownSchema) {
		t.Fatalf("err = %v, want ErrUnknownSchema", err)
	}
	if v := version(t, db); v != 17 {
		t.Fatalf("version changed to %d", v)
	}
}
