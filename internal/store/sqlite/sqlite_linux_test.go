package sqlite

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/store"
)

func TestStoreExclusiveWriterAndDupDescriptorHandoff(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "state")
	first, err := Open(directory, true)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	if second, err := Open(directory, false); !errors.Is(err, store.ErrConflict) {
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

func TestStoreExportReadOnlyAndRejectForeignDatabase(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "state")
	state, err := Open(directory, true)
	if err != nil {
		t.Fatal(err)
	}

	exportDir := filepath.Join(t.TempDir(), "exported")
	if err := os.Mkdir(exportDir, 0o700); err != nil {
		t.Fatal(err)
	}
	exportPath := filepath.Join(exportDir, "silo.db")
	if err := state.ExportDatabase(t.Context(), exportPath); err != nil {
		t.Fatalf("ExportDatabase failed: %v", err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}

	ro, err := OpenReadOnly(t.Context(), exportPath)
	if err != nil {
		t.Fatalf("OpenReadOnly failed: %v", err)
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}
	if err := CreateWriterLock(exportDir); err != nil {
		t.Fatalf("CreateWriterLock failed: %v", err)
	}
	reopened, err := Open(exportDir, false)
	if err != nil {
		t.Fatalf("Open exported state failed: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	// Reject a foreign SQLite file with wrong application_id.
	foreignDir := filepath.Join(t.TempDir(), "foreign")
	if err := os.Mkdir(foreignDir, 0o700); err != nil {
		t.Fatal(err)
	}
	foreignDB := filepath.Join(foreignDir, "silo.db")
	db, err := sql.Open("sqlite", foreignDB)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec("CREATE TABLE other(id INTEGER PRIMARY KEY)")
	_ = db.Close()
	_ = os.Chmod(foreignDB, 0o600)
	_ = os.WriteFile(filepath.Join(foreignDir, "writer.lock"), nil, 0o600)
	if roForeign, err := OpenReadOnly(t.Context(), foreignDB); err == nil {
		_ = roForeign.Close()
		t.Fatal("OpenReadOnly accepted foreign database")
	}
	if opened, err := Open(foreignDir, false); !errors.Is(err, store.ErrRecovery) {
		if opened != nil {
			_ = opened.Close()
		}
		t.Fatalf("foreign database accepted: %v", err)
	}
}

func TestExportDatabaseSerializesWithWriteTx(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "state")
	state, err := Open(directory, true)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	exportDir := filepath.Join(t.TempDir(), "exported")
	if err := os.Mkdir(exportDir, 0o700); err != nil {
		t.Fatal(err)
	}
	exportPath := filepath.Join(exportDir, "silo.db")

	txStarted := make(chan struct{})
	releaseTx := make(chan struct{})
	txDone := make(chan error, 1)
	go func() {
		txDone <- state.Database().WriteTx(t.Context(), func(*sql.Tx) error {
			close(txStarted)
			<-releaseTx
			return nil
		})
	}()
	<-txStarted

	exportDone := make(chan error, 1)
	go func() {
		exportDone <- state.ExportDatabase(t.Context(), exportPath)
	}()

	select {
	case err := <-exportDone:
		close(releaseTx)
		t.Fatalf("ExportDatabase completed while WriteTx held writeMu (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseTx)
	if err := <-txDone; err != nil {
		t.Fatalf("WriteTx failed: %v", err)
	}
	if err := <-exportDone; err != nil {
		t.Fatalf("ExportDatabase failed after WriteTx released writeMu: %v", err)
	}
}

func TestStoreOpenResolvesSymlinkedParentHierarchy(t *testing.T) {
	base := t.TempDir()
	realParent := filepath.Join(base, "real-parent")
	if err := os.Mkdir(realParent, 0o700); err != nil {
		t.Fatal(err)
	}
	linkParent := filepath.Join(base, "link-parent")
	if err := os.Symlink(realParent, linkParent); err != nil {
		t.Fatal(err)
	}

	stateViaLink := filepath.Join(linkParent, "state")
	st, err := Open(stateViaLink, true)
	if err != nil {
		t.Fatalf("Open(init=true) through symlinked parent failed: %v", err)
	}
	wantDir := filepath.Join(realParent, "state")
	if st.Directory() != wantDir {
		t.Fatalf("State.Directory() = %q, want resolved %q", st.Directory(), wantDir)
	}
	if err := st.Credentials().WriteFile("secrets", "v1", []byte("ok")); err != nil {
		t.Fatalf("credential WriteFile under resolved state dir failed: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(stateViaLink, false)
	if err != nil {
		t.Fatalf("Open(init=false) through symlinked parent failed: %v", err)
	}
	defer reopened.Close()
	if reopened.Directory() != wantDir {
		t.Fatalf("reopened Directory() = %q, want %q", reopened.Directory(), wantDir)
	}
}

func TestGuardedHandleBlocksUnserializedWrites(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "state"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := t.Context()
	db := st.Handle().Database

	if _, err := db.ExecContext(ctx, "DELETE FROM tenants"); !errors.Is(err, store.ErrWriteTxRequired) {
		t.Fatalf("Handle().Database.ExecContext err = %v, want store.ErrWriteTxRequired", err)
	}
	if tx, err := db.BeginTx(ctx, nil); !errors.Is(err, store.ErrWriteTxRequired) {
		if tx != nil {
			_ = tx.Rollback()
		}
		t.Fatalf("Handle().Database.BeginTx(rw) err = %v, want store.ErrWriteTxRequired", err)
	}
	if _, err := store.WithReadTx(ctx, db, func(tx *sql.Tx) (int, error) {
		var n int
		return n, tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM tenants").Scan(&n)
	}); err != nil {
		t.Fatalf("WithReadTx on guarded handle failed: %v", err)
	}
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM tenants WHERE id = 'nonexistent'")
		return err
	}); err != nil {
		t.Fatalf("WithWriteTx on guarded handle failed: %v", err)
	}
}
