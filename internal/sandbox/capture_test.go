package sandbox

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
)

func TestDeleteSnapshotAndCleanupSnapshotRequireDeletingTombstone(t *testing.T) {
	t.Parallel()
	stateDir := filepath.Join(t.TempDir(), "state")
	st, err := store.Open(stateDir, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})

	db := st.Database()
	ctx := t.Context()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	snapID := "ckpt-ready-unpub"
	snapDir := filepath.Join(stateDir, "snapshots", snapID)
	if err := os.MkdirAll(snapDir, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(snapDir, "manifest.json")
	if err := os.WriteFile(marker, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if _, err := tx.ExecContext(ctx, "INSERT INTO tenants(id, token_hash, max_sandboxes, max_storage_mib) VALUES('tenant', 'hash', 4, 1024)"); err != nil {
			return err
		}
		if _, err := q.InsertSnapshot(ctx, dbgen.InsertSnapshotParams{
			ID:              snapID,
			Kind:            snapshot.KindNameCheckpoint,
			TenantID:        "tenant",
			SourceSandboxID: "sb-origin",
			State:           "capturing",
			Published:       0,
			StorageMib:      64,
			HostBytes:       1024,
			CreatedAt:       now,
		}); err != nil {
			return err
		}
		_, err := q.MarkSnapshotReady(ctx, dbgen.MarkSnapshotReadyParams{
			Published:      0,
			ManifestSha256: snapshot.HashManifest([]byte(`{}`)),
			HostBytes:      1024,
			ID:             snapID,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	svc := &Service{
		database:  db,
		dataDir:   stateDir,
		snapshots: st.Snapshots(),
	}

	// 1) DeleteSnapshot SQL must refuse a state='ready', published=0 row.
	var deleted int64
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		var delErr error
		deleted, delErr = dbgen.New(tx).DeleteSnapshot(ctx, snapID)
		return delErr
	}); err != nil {
		t.Fatal(err)
	}
	if deleted != 0 {
		t.Fatalf("DeleteSnapshot removed %d rows for state='ready', want 0", deleted)
	}

	// 2) cleanupSnapshot must refuse to remove disk files when state != 'deleting'.
	row, err := dbgen.New(db).GetSnapshot(ctx, snapID)
	if err != nil {
		t.Fatal(err)
	}
	removed, err := svc.cleanupSnapshot(ctx, row)
	if err != nil || removed {
		t.Fatalf("cleanupSnapshot on ready row = (%v, %v), want (false, nil)", removed, err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("cleanupSnapshot deleted files for non-deleting snapshot: %v", err)
	}

	// 3) Once marked deleting, cleanupSnapshot deletes both disk files and DB row.
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).MarkSnapshotDeleting(ctx, snapID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	removed, err = svc.cleanupSnapshot(ctx, row)
	if err != nil || !removed {
		t.Fatalf("cleanupSnapshot on deleting row = (%v, %v), want (true, nil)", removed, err)
	}
	if _, err := os.Stat(snapDir); !os.IsNotExist(err) {
		t.Fatalf("expected snapshot directory removed, stat err = %v", err)
	}

	// 4) Missing row returns (true, nil) without error.
	removed, err = svc.cleanupSnapshot(ctx, row)
	if err != nil || !removed {
		t.Fatalf("cleanupSnapshot on missing row = (%v, %v), want (true, nil)", removed, err)
	}
}
