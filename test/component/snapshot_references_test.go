package component_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestPausedCheckpointSurvivesReleaseAndRestart(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	id := sleepSnapshotOf(t, cp, sb.ID)
	before := time.Now()
	shot := checkpointSandbox(t, cp, sb.ID)
	if shot.CreatedAt.Before(before) || snapshotOf(t, cp.DB, shot.ID) != id {
		t.Fatalf("checkpoint should have its own creation time and reference %s: %+v", id, shot)
	}
	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	cp.Reopen(t, nil)
	assertStorage(t, cp, sb.Shape.MemoryMiB+sb.Shape.DiskMiB)
	assertVerification(t, cp, 1, 0)
	got, err := cp.App.Catalog.GetCheckpoint(ctx, cp.Tenant, shot.ID)
	if err != nil || got.SandboxID != sb.ID || !got.CreatedAt.Equal(shot.CreatedAt) {
		t.Fatalf("checkpoint after release = %+v, %v", got, err)
	}
	clone, err := cp.App.Sandbox.ClaimCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ClaimCheckpointRequest{})
	if err != nil || clone.Sandbox.ProvisionSource != types.ProvisionClone || clone.Sandbox.ID == sb.ID {
		t.Fatalf("claim after release = %+v, %v", clone, err)
	}
	var backing string
	if err := cp.DB.QueryRowContext(ctx, `SELECT backing_snapshot_id FROM vms WHERE id=?`, clone.Sandbox.VMID).Scan(&backing); err != nil || backing != id {
		t.Fatalf("clone backing = %s, %v, want %s", backing, err, id)
	}
	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", shot.ID); err != nil {
		t.Fatal(err)
	}
	assertStorage(t, cp, sb.Shape.DiskMiB)
	assertNoSnapshotsOnDisk(t, cp.StateDir)
}

func TestLastReferenceReleasesQuotaBeforeDiskCleanup(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"template", "checkpoint", "resume", "release", "purge"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			cp := harness.OpenControlPlane(t, nil)
			ctx := t.Context()
			shape := harness.DefaultShape
			limit := shape.DiskMiB + shape.MemoryMiB
			var id string
			var remove func() error
			if op == "template" {
				built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "", types.CreateTemplateRequest{
					Image: harness.DefaultImage,
					Shape: shape,
				})
				if err != nil {
					t.Fatal(err)
				}
				id = snapshotOf(t, cp.DB, built.ID)
				remove = func() error {
					return cp.App.Sandbox.DeleteTemplate(ctx, cp.Tenant, "", built.ID)
				}
			} else {
				sb := claimNoneSandbox(t, cp, cp.Tenant, "")
				if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
					t.Fatal(err)
				}
				id = sleepSnapshotOf(t, cp, sb.ID)
				expired := checkpointSandbox(t, cp, sb.ID)
				if op != "checkpoint" {
					limit += shape.DiskMiB
				}
				switch op {
				case "checkpoint":
					last := checkpointSandbox(t, cp, sb.ID)
					if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
						t.Fatal(err)
					}
					remove = func() error {
						return cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", last.ID)
					}
				case "resume":
					remove = func() error {
						_, err := cp.App.Sandbox.Resume(ctx, cp.Tenant, "", sb.ID)
						return err
					}
				case "release":
					remove = func() error {
						_, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", sb.ID, time.Time{})
						return err
					}
				case "purge":
					if _, err := cp.DB.ExecContext(ctx, `UPDATE sandboxes SET state='quarantined' WHERE id=?`, sb.ID); err != nil {
						t.Fatal(err)
					}
					remove = func() error {
						_, err := cp.App.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
							Op:    types.QuarantineOpPurge,
							Kind:  types.QuarantineKindSandbox,
							ID:    sb.ID,
							Force: true,
						})
						return err
					}
				}
				expireResource(t, cp, expired.ID, time.Now().Add(-time.Minute))
			}
			assertStorage(t, cp, limit)
			if _, err := cp.App.Tenants.PutTenant(ctx, cp.Root, types.Tenant{
				ID:            cp.Tenant.TenantID,
				Token:         harness.TenantToken,
				MaxSandboxes:  16,
				MaxStorageMiB: limit,
			}); err != nil {
				t.Fatal(err)
			}
			req := types.ClaimSandboxRequest{
				Image: harness.DefaultImage,
				Shape: harness.ShapePtr(shape),
			}
			if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", req); !errors.Is(err, tenant.ErrQuotaExceeded) {
				t.Fatalf("claim at quota = %v", err)
			}
			// An unsafe staging path makes the store reject disk cleanup, even as root.
			if _, err := cp.DB.ExecContext(ctx, `UPDATE snapshots SET raw_dir=? WHERE id=?`, cp.StateDir, id); err != nil {
				t.Fatal(err)
			}
			if err := remove(); err != nil {
				t.Fatal(err)
			}
			if state := snapshotState(t, cp.DB, id); state != "deleting" {
				t.Fatalf("last reference removed but snapshot state=%q", state)
			}
			var remaining int64
			if op == "resume" {
				remaining = shape.DiskMiB
			}
			assertStorage(t, cp, remaining)
			if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", req); err != nil {
				t.Fatalf("quota unavailable before GC: %v", err)
			}
			if _, err := cp.DB.ExecContext(ctx, `UPDATE snapshots SET raw_dir='' WHERE id=?`, id); err != nil {
				t.Fatal(err)
			}
			collectBatch(t, cp, 1, false, types.GCItem{
				Kind: "snapshot",
				ID:   id,
			})
		})
	}
}

// Finish listing even if the caller cancels after SQLite accepts the query.
// This isolates cancellation at the boundary between enumeration and disk I/O.
type cancelVerificationDB struct {
	store.DBTX

	cancel context.CancelFunc
}

func (db cancelVerificationDB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	rows, err := db.DBTX.QueryContext(context.WithoutCancel(ctx), query, args...)
	db.cancel()
	return rows, err
}

func TestDoctorCancellationAfterSnapshotQuery(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	checkpointSandbox(t, cp, sb.ID)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db := cancelVerificationDB{
		DBTX:   cp.DB,
		cancel: cancel,
	}
	verified, remnants, err := sandbox.VerifyReadySnapshots(ctx, db, cp.App.State.Snapshots())
	if !errors.Is(err, context.Canceled) || verified != 0 || remnants != 0 {
		t.Fatalf("canceled verification returned (%d, %d, %v)", verified, remnants, err)
	}
}

func TestStartupRetiresInterruptedCapturesAndVerifiesOnlyReferences(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	kept := checkpointSandbox(t, cp, sb.ID)
	orphan, dir := orphanReadySnapshot(t, cp, sb.ID)
	interrupted, _ := orphanReadySnapshot(t, cp, sb.ID)
	if _, err := cp.DB.ExecContext(ctx, `UPDATE snapshots SET state='capturing' WHERE id=?`, interrupted); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, "manifest.json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	assertVerification(t, cp, 1, 1)
	cost := sb.Shape.DiskMiB + sb.Shape.MemoryMiB
	assertStorage(t, cp, sb.Shape.DiskMiB+3*cost)
	cp.Reopen(t, nil)
	assertStorage(t, cp, sb.Shape.DiskMiB+cost)
	assertVerification(t, cp, 1, 0)
	for _, id := range []string{orphan, interrupted} {
		if snapshotState(t, cp.DB, id) != "deleting" {
			t.Fatalf("startup did not retire %s", id)
		}
		if _, err := os.Stat(filepath.Join(cp.StateDir, "snapshots", id)); err != nil {
			t.Fatalf("startup removed files before GC: %v", err)
		}
	}
	collectBatch(t, cp, 64, false, types.GCItem{
		Kind: "snapshot",
		ID:   orphan,
	}, types.GCItem{
		Kind: "snapshot",
		ID:   interrupted,
	})
	if _, err := cp.App.Catalog.GetCheckpoint(ctx, cp.Tenant, kept.ID); err != nil {
		t.Fatal(err)
	}
	var violations int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_foreign_key_check`).Scan(&violations); err != nil || violations != 0 {
		t.Fatalf("foreign key violations = %d, %v", violations, err)
	}
}

func TestIncompletePersistentCaptureRejectedWithoutBreakingCatalog(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "", types.CreateTemplateRequest{
		Image: harness.DefaultImage,
		Shape: harness.DefaultShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	id := snapshotOf(t, cp.DB, built.ID)
	path := filepath.Join(cp.StateDir, "snapshots", id, "manifest.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var manifest snapshot.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, files := range []map[string]string{
		{
			"disk.raw": manifest.Files["disk.raw"],
		},
		nil,
	} {
		manifest.Files = files
		data, err = json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := cp.DB.ExecContext(ctx, `UPDATE snapshots SET manifest_sha256=? WHERE id=?`, snapshot.HashManifest(data), id); err != nil {
			t.Fatal(err)
		}
		if _, _, err := sandbox.VerifyReadySnapshots(ctx, cp.DB, cp.App.State.Snapshots()); err == nil {
			t.Fatalf("verified incomplete capture: %v", files)
		}
		if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
			TemplateID: built.ID,
		}); err == nil {
			t.Fatal("claimed damaged template")
		}
	}
	if err := os.Rename(filepath.Dir(path), filepath.Join(cp.StateDir, "missing")); err != nil {
		t.Fatal(err)
	}
	if got, err := cp.App.Catalog.GetTemplate(ctx, cp.Tenant, built.ID); err != nil || got.Image != built.Image || got.Shape != built.Shape {
		t.Fatalf("template without manifest = %+v, %v", got, err)
	}
	if list, err := cp.App.Catalog.Templates(ctx, cp.Tenant); err != nil || len(list) != 1 || list[0].ID != built.ID {
		t.Fatalf("templates without manifest = %+v, %v", list, err)
	}
}

func TestCheckpointRejectsWrongManifestOwnerBeforeRestore(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot := checkpointSandbox(t, cp, sb.ID)
	id := snapshotOf(t, cp.DB, shot.ID)
	path := filepath.Join(cp.StateDir, "snapshots", id, "manifest.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var manifest snapshot.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	assertVerification(t, cp, 1, 0)
	launches := cp.Backend.Count("launch")
	manifest.TenantID = ""
	data, err = json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o444); err != nil {
		t.Fatal(err)
	}
	// Keep the digest consistent so verification must check ownership.
	if _, err := cp.DB.ExecContext(ctx, `UPDATE snapshots SET manifest_sha256=? WHERE id=?`, snapshot.HashManifest(data), id); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sandbox.VerifyReadySnapshots(ctx, cp.DB, cp.App.State.Snapshots()); err == nil {
		t.Fatal("offline verification accepted the wrong owner")
	}
	if _, err := cp.App.Sandbox.ClaimCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ClaimCheckpointRequest{}); err == nil {
		t.Fatal("claim accepted the wrong owner")
	}
	if cp.Backend.Count("launch") != launches || cp.App.State.Snapshots().Pinned(id) {
		t.Fatal("owner mismatch launched a VM or leaked a pin")
	}
}

func TestReservationsWaitForDeletingWriter(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot := checkpointSandbox(t, cp, sb.ID)
	id := snapshotOf(t, cp.DB, shot.ID)
	if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	suspended := sleepSnapshotOf(t, cp, sb.ID)
	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "", types.CreateTemplateRequest{
		Image: harness.DefaultImage,
		Shape: harness.DefaultShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	templateSnapshot := snapshotOf(t, cp.DB, built.ID)
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			TemplateID: built.ID,
			Shape:      harness.DefaultShape,
			Target:     1,
		},
	})
	launches := cp.Backend.Count("launch")
	operations := []struct {
		name string
		want error
		run  func() error
	}{
		{"claim", sandbox.ErrNotFound, func() error {
			_, err := cp.App.Sandbox.ClaimCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ClaimCheckpointRequest{})
			return err
		}},
		{"fork", sandbox.ErrNotFound, func() error {
			_, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ForkRequest{
				Count: 1,
			})
			return err
		}},
		{"resume", sandbox.ErrConflict, func() error {
			_, err := cp.App.Sandbox.Resume(ctx, cp.Tenant, "", sb.ID)
			return err
		}},
		{"refill", nil, func() error {
			return cp.App.Sandbox.MaintainWarmPool(ctx)
		}},
	}
	started := make(chan struct{}, len(operations))
	results := make(chan error, len(operations))
	err = cp.DB.WriteTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM checkpoints WHERE id=?`, shot.ID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM templates WHERE id=?`, built.ID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE sandboxes SET state='terminated', suspended_snapshot_id=NULL WHERE id=?`, sb.ID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE snapshots SET state='deleting' WHERE id IN (?,?,?)`, id, suspended, templateSnapshot); err != nil {
			return err
		}
		// Concurrent WAL readers still see the ready checkpoint until commit.
		if _, err := cp.App.Catalog.GetCheckpoint(ctx, cp.Tenant, shot.ID); err != nil {
			return fmt.Errorf("WAL view before commit: %w", err)
		}
		if list, err := cp.App.Catalog.Checkpoints(ctx, cp.Tenant); err != nil || len(list) != 1 {
			return fmt.Errorf("WAL list before commit: %+v, %v", list, err)
		}
		for _, op := range operations {
			go func() {
				started <- struct{}{}
				if err := op.run(); !errors.Is(err, op.want) {
					results <- fmt.Errorf("%s after deletion = %v, want %v", op.name, err, op.want)
					return
				}
				results <- nil
			}()
		}
		for range operations {
			<-started
		}
		select {
		case err := <-results:
			return fmt.Errorf("reservation completed before writer committed: %v", err)
		case <-time.After(50 * time.Millisecond):
			return nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	for range operations {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if cp.Backend.Count("launch") != launches {
		t.Fatal("an operation launched a VM from the stale WAL view")
	}
	collectBatch(t, cp, 3, false, types.GCItem{
		Kind: "snapshot",
		ID:   id,
	}, types.GCItem{
		Kind: "snapshot",
		ID:   suspended,
	}, types.GCItem{
		Kind: "snapshot",
		ID:   templateSnapshot,
	})
}
