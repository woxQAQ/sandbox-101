package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/test/fake"
	"github.com/woxQAQ/silo/types"
)

func TestIsSnapshotExpiredHandlesWholeAndFractionalRFC3339Nano(t *testing.T) {
	t.Parallel()
	wholeSecond := time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)
	snap := dbgen.Snapshot{
		ExpiresAt: wholeSecond.Format(time.RFC3339Nano),
	}
	// Whole-second timestamp ends in 'Z', which lexicographically sorts after '.'.
	// Expiration must compare parsed instants rather than raw strings.
	before := wholeSecond.Add(-1 * time.Nanosecond)
	after := wholeSecond.Add(500 * time.Millisecond)
	if isSnapshotExpired(snap, before) {
		t.Fatalf("expected snapshot at %s not to be expired at %s", snap.ExpiresAt, before)
	}
	if !isSnapshotExpired(snap, wholeSecond) {
		t.Fatalf("expected snapshot at %s to be expired at exact boundary", snap.ExpiresAt)
	}
	if !isSnapshotExpired(snap, after) {
		t.Fatalf("expected snapshot at %s to be expired at %s", snap.ExpiresAt, after)
	}
	if isSnapshotExpired(dbgen.Snapshot{
		ExpiresAt: "",
	}, after) {
		t.Fatal("snapshot without expires_at must never expire")
	}
}

func TestMergedPublishedExpiresAt(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)

	// Unpublished snapshot uses requested TTL directly.
	got := mergedPublishedExpiresAt(dbgen.Snapshot{
		Published: 0,
	}, now, 60)
	want := now.Add(60 * time.Second).Format(time.RFC3339Nano)
	if got != want {
		t.Fatalf("unpublished publish = %q, want %q", got, want)
	}

	// Active published snapshot is never shortened by a smaller TTL.
	existing := dbgen.Snapshot{
		Published: 1,
		ExpiresAt: now.Add(120 * time.Second).Format(time.RFC3339Nano),
	}
	if got := mergedPublishedExpiresAt(existing, now, 30); got != existing.ExpiresAt {
		t.Fatalf("shorter ttl overwrote existing expires_at: got %q want %q", got, existing.ExpiresAt)
	}

	// Larger TTL extends active published snapshot.
	wantLong := now.Add(300 * time.Second).Format(time.RFC3339Nano)
	if got := mergedPublishedExpiresAt(existing, now, 300); got != wantLong {
		t.Fatalf("longer ttl = %q, want %q", got, wantLong)
	}

	// TTL 0 upgrades active published snapshot to never-expire.
	if got := mergedPublishedExpiresAt(existing, now, 0); got != "" {
		t.Fatalf("ttl 0 upgrade = %q, want empty", got)
	}

	// Permanent published snapshot stays permanent even if republished with a finite TTL.
	if got := mergedPublishedExpiresAt(dbgen.Snapshot{
		Published: 1,
		ExpiresAt: "",
	}, now, 60); got != "" {
		t.Fatalf("permanent snapshot shortened to %q", got)
	}

	// Expired published snapshot resets cleanly to the newly requested TTL.
	expired := dbgen.Snapshot{
		Published: 1,
		ExpiresAt: now.Add(-10 * time.Second).Format(time.RFC3339Nano),
	}
	if got := mergedPublishedExpiresAt(expired, now, 45); got != now.Add(45*time.Second).Format(time.RFC3339Nano) {
		t.Fatalf("republishing expired snapshot = %q", got)
	}
}

func TestLoadAndPinPublishedSnapshotHoldsPinBeforeCloneAndReleasesOnError(t *testing.T) {
	t.Parallel()
	state, err := store.Open(filepath.Join(t.TempDir(), "state"), true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = state.Close()
	})

	db := state.Database()
	ctx := context.Background()
	svc := &Service{
		database:  db,
		dataDir:   state.DataDir(),
		snapshots: state.Snapshots(),
	}
	now := time.Now().UTC()
	snapID := "ckpt-pin-unit"
	manifest := store.MarshalDoc(SnapshotManifest{
		Format:   1,
		ID:       snapID,
		Kind:     snapshot.KindNameCheckpoint,
		TenantID: "tenant",
		Image:    "sha256:test",
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 128,
			DiskMiB:   64,
		},
		CreatedAt: now,
	})
	snapDir := state.Snapshots().Dir(snapID)
	if err := os.MkdirAll(snapDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapDir, "manifest.json"), manifest, 0o600); err != nil {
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
			Published:       1,
			StorageMib:      192,
			HostBytes:       1024,
			ExpiresAt:       now.Add(60 * time.Second).Format(time.RFC3339Nano),
			CreatedAt:       now.Format(time.RFC3339Nano),
		}); err != nil {
			return err
		}
		_, err := q.MarkSnapshotReady(ctx, dbgen.MarkSnapshotReadyParams{
			Published:      1,
			ManifestSha256: snapshot.HashManifest(manifest),
			HostBytes:      1024,
			ID:             snapID,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Error paths (missing snapshot or wrong tenant) must never leak a pin.
	if _, _, _, err := svc.loadAndPinPublishedSnapshot(ctx, auth.Principal{
		TenantID: "tenant",
	}, "ckpt-missing", snapshot.KindNameCheckpoint); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing snapshot err = %v, want ErrNotFound", err)
	}
	if svc.snapshots.Pinned("ckpt-missing") {
		t.Fatal("missing snapshot leaked a pin")
	}
	if _, _, _, err := svc.loadAndPinPublishedSnapshot(ctx, auth.Principal{
		TenantID: "other",
	}, snapID, snapshot.KindNameCheckpoint); !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign tenant err = %v, want ErrNotFound", err)
	}
	if svc.snapshots.Pinned(snapID) {
		t.Fatal("foreign tenant failure leaked a pin")
	}

	// Successful load immediately pins the snapshot before any clone starts,
	// preventing retireExpiredSnapshot from marking it deleting.
	_, _, releasePin, err := svc.loadAndPinPublishedSnapshot(ctx, auth.Principal{
		TenantID: "tenant",
	}, snapID, snapshot.KindNameCheckpoint)
	if err != nil {
		t.Fatal(err)
	}
	if !svc.snapshots.Pinned(snapID) {
		t.Fatal("expected snapshot to be pinned immediately after loadAndPinPublishedSnapshot")
	}

	outcome, err := svc.retireReadySnapshot(ctx, snapID, retireExpiredMode, now.Add(120*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if outcome != retireUnpublished {
		t.Fatalf("retireExpiredSnapshot while pinned = %v, want retireUnpublished", outcome)
	}
	row, err := dbgen.New(db).GetSnapshot(ctx, snapID)
	if err != nil {
		t.Fatal(err)
	}
	if row.State != "ready" || row.Published != 0 || row.ExpiresAt != "" {
		t.Fatalf("pinned expired snapshot state = (%s, pub=%d, exp=%q), want (ready, pub=0, exp=\"\")", row.State, row.Published, row.ExpiresAt)
	}

	// Re-calling retireExpiredSnapshot after unpublish must report retireNoop
	// (no write, no false Deferred report).
	secondOutcome, err := svc.retireReadySnapshot(ctx, snapID, retireExpiredMode, now.Add(120*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if secondOutcome != retireNoop {
		t.Fatalf("retireExpiredSnapshot on already-unpublished snapshot = %v, want retireNoop", secondOutcome)
	}

	releasePin()
	if svc.snapshots.Pinned(snapID) {
		t.Fatal("pin still held after releasePin")
	}

	// Re-publishing with a past deadline and zero references transitions directly to retireDeleting.
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).SetSnapshotPublished(ctx, dbgen.SetSnapshotPublishedParams{
			Published: 1,
			ExpiresAt: now.Add(-time.Second).Format(time.RFC3339Nano),
			ID:        snapID,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	deleteOutcome, err := svc.retireReadySnapshot(ctx, snapID, retireExpiredMode, now)
	if err != nil {
		t.Fatal(err)
	}
	if deleteOutcome != retireDeleting {
		t.Fatalf("retireExpiredSnapshot unreferenced expired = %v, want retireDeleting", deleteOutcome)
	}
}

func TestCollectSkipsQuarantinedDeletingVMs(t *testing.T) {
	t.Parallel()
	stateDir := filepath.Join(t.TempDir(), "state")
	state, err := store.Open(stateDir, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = state.Close()
	})

	db := state.Database()
	ctx := context.Background()
	now := time.Now().UTC().Format(time.RFC3339Nano)

	insertDeletingVM := func(tx *sql.Tx, id string, slot int64, sandboxID, quarantineReason string) error {
		q := dbgen.New(tx)
		if _, err := q.InsertVM(ctx, dbgen.InsertVMParams{
			ID:            id,
			Slot:          slot,
			TenantID:      "tenant",
			SandboxID:     sandboxID,
			Purpose:       "sandbox",
			State:         "deleting",
			Instance:      "run-1",
			Directory:     filepath.Join(stateDir, "vms", id),
			ImageDigest:   "sha256:test",
			Vcpus:         1,
			MemoryMib:     128,
			DiskMib:       64,
			HostBytes:     1024,
			HostMemoryMib: 128,
			NetworkMode:   types.PolicyModeNone,
			NetworkPolicy: []byte(`{}`),
			CreatedAt:     now,
		}); err != nil {
			return err
		}
		if quarantineReason != "" {
			if _, err := tx.ExecContext(ctx, "UPDATE vms SET quarantine_reason = ? WHERE id = ?", quarantineReason, id); err != nil {
				return err
			}
		}
		return nil
	}

	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if _, err := tx.ExecContext(ctx, "INSERT INTO tenants(id, token_hash, max_sandboxes, max_storage_mib) VALUES('tenant', 'hash', 4, 1024)"); err != nil {
			return err
		}
		// 1. Deleting VM carrying a quarantine_reason (e.g., interrupted quarantine purge).
		if err := insertDeletingVM(tx, "vm-q-reason", 1, "", "corrupt"); err != nil {
			return err
		}
		// 2. Normal deleting VM (empty quarantine_reason) still referenced by a quarantined sandbox.
		if err := insertDeletingVM(tx, "vm-q-sandbox", 2, "sb-q", ""); err != nil {
			return err
		}
		if _, err := q.InsertSandbox(ctx, dbgen.InsertSandboxParams{
			ID:               "sb-q",
			TenantID:         "tenant",
			State:            types.StateQuarantined,
			VmID:             "vm-q-sandbox",
			ImageDigest:      "sha256:test",
			Vcpus:            1,
			MemoryMib:        128,
			DiskMib:          64,
			ProvisionSource:  "cold",
			CreationEpoch:    "epoch-1",
			TokenDigest:      "tok",
			Settings:         []byte(`{}`),
			ConfigRevision:   1,
			QuarantineReason: "corrupt",
			CreatedAt:        now,
		}); err != nil {
			return err
		}
		// 3. Normal unowned deleting VM that GC should collect.
		return insertDeletingVM(tx, "vm-normal", 3, "", "")
	}); err != nil {
		t.Fatal(err)
	}

	svc := &Service{
		database:       db,
		dataDir:        stateDir,
		snapshots:      state.Snapshots(),
		backend:        fake.NewBackend(),
		lifecycleLocks: &syncutil.KeyedLocks[string]{},
		configLocks:    &syncutil.KeyedLocks[string]{},
		vmLocks:        &syncutil.KeyedLocks[string]{},
	}

	dry, err := svc.Collect(ctx, true, 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(dry.Candidates) != 1 || dry.Candidates[0].ID != "vm-normal" {
		t.Fatalf("dry-run Collect candidates = %+v, want only vm-normal", dry.Candidates)
	}

	res, err := svc.Collect(ctx, false, 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Collected) != 1 || res.Collected[0].ID != "vm-normal" || len(res.Deferred) != 0 {
		t.Fatalf("Collect result = %+v, want only vm-normal collected", res)
	}

	q := dbgen.New(db)
	if _, err := q.GetVM(ctx, "vm-normal"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected vm-normal deleted by GC, got err=%v", err)
	}
	for _, kept := range []string{"vm-q-reason", "vm-q-sandbox"} {
		if _, err := q.GetVM(ctx, kept); err != nil {
			t.Fatalf("expected quarantined deleting VM %s preserved by GC, got err=%v", kept, err)
		}
	}
}
