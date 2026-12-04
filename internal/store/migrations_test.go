package store_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/woxQAQ/haven/internal/store"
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
		err = store.Migrate(ctx, db, func(tx *sql.Tx) error {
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
		if commit && (version != int(store.Version) || application != store.ApplicationID || tables != 3) {
			t.Fatalf("committed initialization incomplete: version=%d application=%d tables=%d", version, application, tables)
		}
	}

	for _, invalid := range []any{
		nil,
		-1,
		0.5,
		"invalid",
	} {
		for _, column := range []string{
			"max_sandboxes",
			"max_storage_mib",
		} {
			if _, err := db.Exec("UPDATE tenants SET "+column+"=? WHERE id='owner'", invalid); err == nil {
				t.Fatalf("%s accepted invalid budget %v", column, invalid)
			}
		}
	}
	if err = store.Migrate(ctx, db, func(*sql.Tx) error {
		t.Fatal("repeated migration ran initialization")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = db.QueryRow("SELECT COUNT(*) FROM tenants WHERE id='owner'").Scan(&count); err != nil || count != 1 {
		t.Fatalf("repeated migration changed existing facts: count=%d err=%v", count, err)
	}
	if err = db.QueryRow("SELECT COUNT(*) FROM goose_db_version WHERE version_id=? AND is_applied", store.Version).Scan(&count); err != nil || count != 1 {
		t.Fatalf("baseline was not recorded exactly once: count=%d err=%v", count, err)
	}
}

func TestSQLiteMigrationRejectsUnsupportedOrigins(t *testing.T) {
	for name, seed := range map[string]string{
		"unversioned foreign":     "CREATE TABLE foreign_state(id TEXT)",
		"legacy":                  "PRAGMA application_id=1212241486; PRAGMA user_version=10",
		"future":                  "PRAGMA application_id=1212241486; PRAGMA user_version=999",
		"previous warm layout":    "PRAGMA application_id=1212241486; PRAGMA user_version=9",
		"previous v11":            "PRAGMA application_id=1212241486; PRAGMA user_version=11",
		"foreign application":     "PRAGMA application_id=42",
		"missing goose history":   "PRAGMA application_id=1212241486",
		"malformed goose history": "CREATE TABLE goose_db_version(unrelated TEXT)",
	} {
		t.Run(name, func(t *testing.T) {
			db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "metadata.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err = db.Exec(seed); err != nil {
				t.Fatal(err)
			}
			if err = store.Migrate(context.Background(), db, nil); err == nil {
				t.Fatal("unsupported migration origin accepted")
			}
			var tables int
			if err = db.QueryRow("SELECT COUNT(*) FROM sqlite_schema WHERE name='operations'").Scan(&tables); err != nil || tables != 0 {
				t.Fatalf("rejected origin received control schema: tables=%d err=%v", tables, err)
			}
		})
	}
}

// The baseline defines the current development schema: the derived host budget
// replaced the reservation table, so both the exact business tables and the
// absence of the retired ledger are checked against a real store.
func TestSQLiteBaselineTableInventory(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "inventory.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err = store.Migrate(context.Background(), db, nil); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"deletion_claims",
		"image_caches",
		"images",
		"operation_steps",
		"operations",
		"quota_resources",
		"sandboxes",
		"snapshot_source_leases",
		"snapshots",
		"tenants",
		"vm_generations",
		"vms",
	}
	rows, err := db.Query("SELECT name FROM sqlite_schema WHERE type='table' AND name<>'goose_db_version' AND name NOT LIKE 'sqlite_%' ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		got = append(got, name)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("baseline table count changed: %v", got)
	}
	for index, name := range want {
		if got[index] != name {
			t.Fatalf("baseline table inventory changed: %v", got)
		}
	}
	var version int
	if err = db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 0 {
		t.Fatalf("baseline user_version: %d %v", version, err)
	}
}
