package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

// The empty-store transaction includes both the baseline and its identity.
func TestSQLiteMigrationTransaction(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "metadata.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	denied := errors.New("initialization failed after schema write")
	for _, commit := range []bool{
		false,
		true,
	} {
		err = migrate(ctx, db, func(tx *sql.Tx) error {
			if _, err := tx.Exec("INSERT INTO tenants VALUES('owner','token-hash',0,0)"); err != nil {
				return err
			}
			if !commit {
				return denied
			}
			return nil
		})
		if commit && err != nil || !commit && !errors.Is(err, denied) {
			t.Fatalf("initialization result: %v", err)
		}
		var version, application, tables int
		if err = db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
			t.Fatal(err)
		}
		if err = db.QueryRow("PRAGMA application_id").Scan(&application); err != nil {
			t.Fatal(err)
		}
		if err = db.QueryRow("SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name IN ('operations','sandboxes','goose_db_version')").Scan(&tables); err != nil {
			t.Fatal(err)
		}
		if !commit && (version != 0 || application != 0 || tables != 0) {
			t.Fatalf("rolled-back initialization survived: version=%d application=%d tables=%d", version, application, tables)
		}
		if commit && (version != int(schemaVersion) || application != applicationID || tables != 3) {
			t.Fatalf("committed initialization incomplete: version=%d application=%d tables=%d", version, application, tables)
		}
	}
	if err = migrate(ctx, db, func(*sql.Tx) error {
		t.Fatal("repeated migration ran initialization")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = db.QueryRow("SELECT COUNT(*) FROM tenants WHERE id='owner'").Scan(&count); err != nil || count != 1 {
		t.Fatalf("repeated migration changed existing facts: count=%d err=%v", count, err)
	}
	if err = db.QueryRow("SELECT COUNT(*) FROM goose_db_version WHERE version_id=? AND is_applied", schemaVersion).Scan(&count); err != nil || count != 1 {
		t.Fatalf("baseline was not recorded exactly once: count=%d err=%v", count, err)
	}
}
