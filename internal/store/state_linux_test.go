package store

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestStoreExclusiveWriterAndDupDescriptorHandoff(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "state")
	first, err := Open(directory, true)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	if second, err := Open(directory, false); !errors.Is(err, ErrConflict) {
		if second != nil {
			_ = second.Close()
		}
		t.Fatalf("second writer accepted: %v", err)
	}

	// Simulate an inherited fd across a concurrent fork before CLOEXEC.
	duplicate, err := unix.Dup(int(first.lock.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(duplicate)

	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := Open(directory, false)
	if err != nil {
		t.Fatalf("reopen after Close failed while dup fd stayed open: %v", err)
	}
	defer next.Close()
	if err := next.QuickCheck(t.Context()); err != nil {
		t.Fatalf("QuickCheck failed: %v", err)
	}
}

func TestStoreRejectsForeignDatabaseAndBackupRoundTrip(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "state")
	state, err := Open(directory, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := state.Credentials().EnsureSandboxToken("sb-1", ""); err != nil {
		t.Fatal(err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}

	backupDir := filepath.Join(t.TempDir(), "backup")
	if _, err := BackupState(t.Context(), directory, backupDir); err != nil {
		t.Fatalf("BackupState failed: %v", err)
	}
	restoredDir := filepath.Join(t.TempDir(), "restored")
	if _, err := RestoreBackup(t.Context(), restoredDir, backupDir); err != nil {
		t.Fatalf("RestoreBackup failed: %v", err)
	}
	restored, err := Open(restoredDir, false)
	if err != nil {
		t.Fatalf("Open restored state failed: %v", err)
	}
	if _, err := restored.Credentials().ReadSandboxToken("sb-1"); err != nil {
		t.Fatalf("restored sandbox token missing: %v", err)
	}
	_ = restored.Close()

	// Reject a foreign SQLite file with wrong application_id.
	foreignDir := filepath.Join(t.TempDir(), "foreign")
	if err := os.Mkdir(foreignDir, 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", filepath.Join(foreignDir, "haven.db"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec("CREATE TABLE other(id INTEGER PRIMARY KEY)")
	_ = db.Close()
	_ = os.Chmod(filepath.Join(foreignDir, "haven.db"), 0o600)
	_ = os.WriteFile(filepath.Join(foreignDir, "writer.lock"), nil, 0o600)
	if opened, err := Open(foreignDir, false); !errors.Is(err, ErrRecovery) {
		if opened != nil {
			_ = opened.Close()
		}
		t.Fatalf("foreign database accepted: %v", err)
	}
}
