package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/test/fake"
	"github.com/woxQAQ/silo/types"
)

func TestDeleteSnapshotAndCleanupSnapshotRequireDeletingTombstone(t *testing.T) {
	t.Parallel()
	stateDir := filepath.Join(t.TempDir(), "state")
	st, err := sqlite.Open(stateDir, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})

	db := st.Database()
	ctx := t.Context()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	snapID := snapshot.NewID()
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
			ID:          snapID,
			TenantID:    "tenant",
			ImageDigest: "sha256:test",
			Vcpus:       1,
			MemoryMib:   128,
			DiskMib:     64,
			State:       "capturing",
			StorageMib:  64,
			HostBytes:   1024,
			CreatedAt:   now,
		}); err != nil {
			return err
		}
		_, err := q.MarkSnapshotReady(ctx, dbgen.MarkSnapshotReadyParams{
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

	// 1) DeleteSnapshot SQL must refuse a state='ready' row.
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
	removed, err := svc.cleanupSnapshot(ctx, snapID)
	if err != nil || removed {
		t.Fatalf("cleanupSnapshot on ready row = (%v, %v), want (false, nil)", removed, err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("cleanupSnapshot deleted files for non-deleting snapshot: %v", err)
	}

	// 3) Once marked deleting, cleanupSnapshot deletes both disk files and DB row.
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		_, err := svc.retireSnapshotIfUnusedInTx(ctx, tx, snapID, true)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	removed, err = svc.cleanupSnapshot(ctx, snapID)
	if err != nil || !removed {
		t.Fatalf("cleanupSnapshot on deleting row = (%v, %v), want (true, nil)", removed, err)
	}
	if _, err := os.Stat(snapDir); !os.IsNotExist(err) {
		t.Fatalf("expected snapshot directory removed, stat err = %v", err)
	}

	// 4) Missing row returns (true, nil) without error.
	removed, err = svc.cleanupSnapshot(ctx, snapID)
	if err != nil || !removed {
		t.Fatalf("cleanupSnapshot on missing row = (%v, %v), want (true, nil)", removed, err)
	}
}

type blockingThawGuest struct {
	*fake.Guest

	observedErrs []error
}

func (g *blockingThawGuest) Thaw(ctx context.Context, _ host.Resource, _ host.GuestThawRequest) (host.GuestFreeze, error) {
	<-ctx.Done()
	g.observedErrs = append(g.observedErrs, ctx.Err())
	return host.GuestFreeze{}, ctx.Err()
}

func TestCaptureRecoveryTimeoutStillPersistsHardFence(t *testing.T) {
	t.Parallel()
	stateDir := filepath.Join(t.TempDir(), "state")
	st, err := sqlite.Open(stateDir, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})

	db, ctx := st.Database(), t.Context()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	settingsDoc := store.MarshalDoc(Settings{
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		TTLSeconds: 60,
		OnExpire:   types.OnExpireKill,
		Deadline:   time.Now().UTC().Add(time.Minute),
	})
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if _, err := tx.ExecContext(ctx, `INSERT INTO tenants(id,token_hash,max_sandboxes,max_storage_mib) VALUES('tenant','hash',4,1024)`); err != nil {
			return err
		}
		for i, pair := range []struct {
			vmID string
			sbID string
		}{
			{"vm-1", "sb-freeze-timeout"},
			{"vm-2", "sb-recover-timeout"},
		} {
			if _, err := q.InsertVM(ctx, dbgen.InsertVMParams{
				ID:            pair.vmID,
				Slot:          int64(i + 1),
				TenantID:      "tenant",
				SandboxID:     pair.sbID,
				Purpose:       "sandbox",
				State:         "running",
				Instance:      "run-1",
				Directory:     filepath.Join(stateDir, "vms", pair.vmID),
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
			if _, err := q.InsertSandbox(ctx, dbgen.InsertSandboxParams{
				ID:              pair.sbID,
				TenantID:        "tenant",
				State:           types.StateRunning,
				VmID:            pair.vmID,
				ImageDigest:     "sha256:test",
				Vcpus:           1,
				MemoryMib:       128,
				DiskMib:         64,
				ProvisionSource: "cold",
				CreationEpoch:   "epoch-1",
				TokenDigest:     "tok-" + pair.sbID,
				Settings:        settingsDoc,
				ConfigRevision:  1,
				CreatedAt:       now,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	guest := &blockingThawGuest{
		Guest: &fake.Guest{},
	}
	svc := &Service{
		database:        db,
		dataDir:         stateDir,
		snapshots:       st.Snapshots(),
		backend:         fake.NewBackend(),
		guest:           guest,
		recoveryTimeout: 40 * time.Millisecond,
	}

	svc.recoverFailedFreeze(ctx, captureParams{
		VM: VMRecord{
			ID:        "vm-1",
			SandboxID: "sb-freeze-timeout",
		},
	}, host.Resource{
		VMID: "vm-1",
	}, "op-1", errs.NewUncertain("test.freeze.timeout"))

	recErr := svc.recoverAndFenceCapture(ctx, captureParams{
		VM: VMRecord{
			ID:        "vm-2",
			SandboxID: "sb-recover-timeout",
		},
	}, &captureRunState{
		resource: host.Resource{
			VMID: "vm-2",
		},
		freezeOpID: "op-2",
		freezeGen:  1,
		freezeHeld: true,
	})
	if !errors.Is(recErr, context.DeadlineExceeded) {
		t.Fatalf("recoverAndFenceCapture err = %v, want context.DeadlineExceeded", recErr)
	}
	if len(guest.observedErrs) != 2 {
		t.Fatalf("expected 2 blocking Thaw timeout observations, got %d (%v)", len(guest.observedErrs), guest.observedErrs)
	}
	for i, observed := range guest.observedErrs {
		if !errors.Is(observed, context.DeadlineExceeded) {
			t.Fatalf("observedErrs[%d] = %v, want context.DeadlineExceeded", i, observed)
		}
	}

	q := dbgen.New(db)
	for _, sbID := range []string{"sb-freeze-timeout", "sb-recover-timeout"} {
		row, err := q.GetSandbox(ctx, sbID)
		if err != nil {
			t.Fatal(err)
		}
		if row.Fenced != 1 {
			t.Fatalf("sandbox %s Fenced = %d after recovery timeout, want 1", sbID, row.Fenced)
		}
		settings, _, err := LoadSettings(ctx, db, sbID)
		if err != nil || settings.FenceReason != FenceReasonUncertainCapture {
			t.Fatalf("sandbox %s FenceReason = %q (%v), want %q", sbID, settings.FenceReason, err, FenceReasonUncertainCapture)
		}
	}
}
