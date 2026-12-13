package migration_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/woxQAQ/silo/internal/migration"
)

func TestInstallBaselineAndVerifyIdentity(t *testing.T) {
	db := openTestDB(t)

	if err := migration.InstallBaseline(t.Context(), db); err != nil {
		t.Fatalf("InstallBaseline failed: %v", err)
	}
	if err := migration.VerifyIdentity(t.Context(), db); err != nil {
		t.Fatalf("VerifyIdentity failed after baseline install: %v", err)
	}

	// Re-installing over an initialized database must fail.
	if err := migration.InstallBaseline(t.Context(), db); err == nil {
		t.Fatal("InstallBaseline accepted an already-initialized database")
	}

	for _, table := range []string{
		"tenants",
		"images",
		"image_references",
		"image_caches",
		"snapshots",
		"templates",
		"checkpoints",
		"boot_caches",
		"vms",
		"sandboxes",
		"idempotency_keys",
	} {
		var strict bool
		err := db.QueryRowContext(t.Context(), `SELECT strict FROM pragma_table_list
			WHERE schema='main' AND type='table' AND name=?`, table).Scan(&strict)
		if err != nil {
			t.Fatalf("inspect table %q: %v", table, err)
		}
		if !strict {
			t.Errorf("table %q is not STRICT", table)
		}
	}
}

func TestInstallBaselineRejectsNonEmptyOrVersionedDB(t *testing.T) {
	t.Run("non-empty tables", func(t *testing.T) {
		db := openTestDB(t)
		if _, err := db.ExecContext(t.Context(), "CREATE TABLE stray(id INTEGER PRIMARY KEY)"); err != nil {
			t.Fatal(err)
		}
		if err := migration.InstallBaseline(t.Context(), db); err == nil {
			t.Fatal("InstallBaseline accepted a non-empty database")
		}
	})

	t.Run("nonzero user_version", func(t *testing.T) {
		db := openTestDB(t)
		if _, err := db.ExecContext(t.Context(), "PRAGMA user_version=1"); err != nil {
			t.Fatal(err)
		}
		if err := migration.InstallBaseline(t.Context(), db); err == nil {
			t.Fatal("InstallBaseline accepted a database with nonzero user_version")
		}
	})
}

func TestVerifyIdentityRejectsForeignOrUnsupportedVersion(t *testing.T) {
	t.Run("uninitialized", func(t *testing.T) {
		db := openTestDB(t)
		if err := migration.VerifyIdentity(t.Context(), db); err == nil {
			t.Fatal("VerifyIdentity accepted an uninitialized database")
		}
	})

	t.Run("foreign application_id", func(t *testing.T) {
		db := openTestDB(t)
		if _, err := db.ExecContext(t.Context(), "PRAGMA application_id=0x12345678"); err != nil {
			t.Fatal(err)
		}
		if err := migration.VerifyIdentity(t.Context(), db); err == nil {
			t.Fatal("VerifyIdentity accepted a foreign application_id")
		}
	})

	t.Run("unsupported user_version", func(t *testing.T) {
		db := openTestDB(t)
		if err := migration.InstallBaseline(t.Context(), db); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(t.Context(), "PRAGMA user_version=1"); err != nil {
			t.Fatal(err)
		}
		if err := migration.VerifyIdentity(t.Context(), db); err == nil {
			t.Fatal("VerifyIdentity accepted an unsupported schema version")
		}
	})
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}
