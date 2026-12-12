package component_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestGCDryRunReportsCandidatesWithoutMutatingState(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	orphanCred := createTestCredential(t, cp, testCredential{
		key:  "DROP",
		val:  "drop-val",
		host: "drop.test",
	})
	doomedVMDir := createDeferredDeletingVM(t, cp)

	dry, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !dry.DryRun || len(dry.Collected) != 0 || len(dry.Candidates) != 2 {
		t.Fatalf("dry-run report = %+v, want 2 candidates and 0 collected", dry)
	}
	if _, err := os.Stat(doomedVMDir); err != nil {
		t.Fatalf("dry-run mutated VM directory: %v", err)
	}
	if _, err := cp.App.State.Credentials().ReadSecretVersion(orphanCred); err != nil {
		t.Fatalf("dry-run mutated orphan credential: %v", err)
	}
}

func TestGCCollectsTombstoneVMsAndOrphanCredentialsWhileKeepingActive(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	refCred := createTestCredential(t, cp, testCredential{
		key:  "KEEP",
		val:  "keep-val",
		host: "keep.test",
	})
	orphanCred := createTestCredential(t, cp, testCredential{
		key:  "DROP",
		val:  "drop-val",
		host: "drop.test",
	})
	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:              harness.DefaultImage,
		Shape:              harness.ShapePtr(harness.DefaultShape),
		TTLSeconds:         60,
		CredentialsVersion: refCred,
		Policy: types.Policy{
			Mode: types.PolicyModeProxy,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	doomedVMDir := createDeferredDeletingVM(t, cp)

	run, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.DryRun || len(run.Collected) != 2 {
		t.Fatalf("gc collect report = %+v, want 2 collected", run)
	}
	if _, err := os.Stat(doomedVMDir); !os.IsNotExist(err) {
		t.Fatalf("deleting VM directory not removed by GC: %v", err)
	}
	if _, err := cp.App.State.Credentials().ReadSecretVersion(orphanCred); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan credential not removed by GC: %v", err)
	}
	if _, err := cp.App.State.Credentials().ReadSecretVersion(refCred); err != nil {
		t.Fatalf("referenced credential removed by GC: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "vms", claimed.Sandbox.VMID)); err != nil {
		t.Fatalf("active sandbox VM directory touched by GC: %v", err)
	}
}

func TestGCCredentialGracePeriodDefersFreshUnreferencedSecrets(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.CredentialGracePeriod = 10 * time.Minute
	})
	ctx := context.Background()

	fresh := createTestCredential(t, cp, testCredential{
		key:  "FRESH",
		val:  "fresh-val",
		host: "fresh.test",
	})
	report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Collected) != 0 || len(report.Deferred) != 1 || report.Deferred[0].ID != fresh {
		t.Fatalf("grace period did not defer fresh secret: %+v", report)
	}
	if _, err := cp.App.State.Credentials().ReadSecretVersion(fresh); err != nil {
		t.Fatalf("fresh secret was deleted during grace period: %v", err)
	}
}

type testCredential struct {
	key  string
	val  string
	host string
}

func createTestCredential(t *testing.T, cp *harness.ControlPlane, spec testCredential) string {
	t.Helper()
	cred, err := cp.App.Credentials.Create(context.Background(), cp.Tenant, types.CredentialsRequest{
		Credentials: map[string]types.CredentialInput{
			spec.key: {
				Value:  spec.val,
				Hosts:  []string{spec.host},
				Header: "Authorization",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return cred.Version
}

func createDeferredDeletingVM(t *testing.T, cp *harness.ControlPlane) string {
	t.Helper()
	ctx := context.Background()
	doomed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = errs.NewUncertain("test.gc.inspect")
	cp.Backend.Mu.Unlock()
	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", doomed.Sandbox.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = nil
	cp.Backend.Mu.Unlock()

	vmDir := filepath.Join(cp.StateDir, "vms", doomed.Sandbox.VMID)
	if _, err := os.Stat(vmDir); err != nil {
		t.Fatalf("expected deferred VM tombstone directory before GC: %v", err)
	}
	return vmDir
}

func createUnpublishedReadySnapshot(t *testing.T, cp *harness.ControlPlane, sbID string) (string, string) {
	t.Helper()
	ctx := t.Context()
	ckpt := checkpointSandbox(t, cp, sbID)
	if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE snapshots SET published=0 WHERE id=?`, ckpt.ID)
		return err
	}); err != nil {
		t.Fatalf("unpublish snapshot %s: %v", ckpt.ID, err)
	}
	return ckpt.ID, filepath.Join(cp.StateDir, "snapshots", ckpt.ID)
}

func installSnapshotTrigger(t *testing.T, db *store.Database, name, ddl string) func() {
	t.Helper()
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("create trigger %s: %v", name, err)
	}
	return func() {
		if _, err := db.ExecContext(ctx, `DROP TRIGGER IF EXISTS `+name); err != nil {
			t.Fatalf("drop trigger %s: %v", name, err)
		}
	}
}

func readSnapshotStateAndPublished(t *testing.T, db *store.Database, snapID string) (string, int) {
	t.Helper()
	var state string
	var published int
	if err := db.QueryRowContext(t.Context(), `SELECT state, published FROM snapshots WHERE id=?`, snapID).Scan(&state, &published); err != nil {
		t.Fatalf("query snapshot %s: %v", snapID, err)
	}
	return state, published
}

func TestGCUnpublishedReadySnapshotTombstonesBeforeDiskRemoval(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := harness.OpenControlPlane(t, nil)
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")

	snapID, snapDir := createUnpublishedReadySnapshot(t, cp, sb.ID)
	if verified, err := sandbox.VerifyReadySnapshots(ctx, cp.DB, cp.App.State.Snapshots()); err != nil || verified != 1 {
		t.Fatalf("initial VerifyReadySnapshots = (%d, %v), want (1, nil)", verified, err)
	}

	// 1) If marking deleting fails, GC must NOT remove the snapshot directory on disk.
	dropMarkFail := installSnapshotTrigger(t, cp.DB, "fail_mark_snap_deleting", `CREATE TRIGGER fail_mark_snap_deleting
		BEFORE UPDATE OF state ON snapshots
		WHEN NEW.state = 'deleting'
		BEGIN
			SELECT RAISE(ABORT, 'injected mark deleting failure');
		END;`)
	if _, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{}); err != nil {
		t.Fatalf("GC Collect with mark-deleting trigger: %v", err)
	}
	dropMarkFail()
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("snapshot directory removed even though MarkSnapshotDeleting failed: %v", err)
	}
	if state, _ := readSnapshotStateAndPublished(t, cp.DB, snapID); state != "ready" {
		t.Fatalf("snapshot state = %q, want ready", state)
	}

	// 2) DryRun reports the unreferenced unpublished snapshot without mutating state.
	dry, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: true,
	})
	if err != nil {
		t.Fatalf("GC DryRun: %v", err)
	}
	if len(dry.Candidates) != 1 || dry.Candidates[0].ID != snapID || len(dry.Collected) != 0 {
		t.Fatalf("GC DryRun report = %+v, want 1 candidate %s", dry, snapID)
	}
	if state, _ := readSnapshotStateAndPublished(t, cp.DB, snapID); state != "ready" {
		t.Fatalf("GC DryRun mutated snapshot state to %q", state)
	}

	// 3) If DeleteSnapshot fails after disk removal, the durable state must ALREADY be
	// 'deleting' so VerifyReadySnapshots never sees a ready row with missing files.
	dropDeleteFail := installSnapshotTrigger(t, cp.DB, "fail_delete_snap", `CREATE TRIGGER fail_delete_snap
		BEFORE DELETE ON snapshots
		BEGIN
			SELECT RAISE(ABORT, 'injected delete snapshot failure');
		END;`)
	report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{})
	if err != nil {
		t.Fatalf("GC Collect with delete trigger: %v", err)
	}
	dropDeleteFail()
	if len(report.Deferred) != 1 || report.Deferred[0].ID != snapID {
		t.Fatalf("expected deferred snapshot %s on delete failure, got %+v", snapID, report)
	}
	if state, _ := readSnapshotStateAndPublished(t, cp.DB, snapID); state != "deleting" {
		t.Fatalf("snapshot state after disk removal = %q, want deleting", state)
	}
	if verified, err := sandbox.VerifyReadySnapshots(ctx, cp.DB, cp.App.State.Snapshots()); err != nil || verified != 0 {
		t.Fatalf("VerifyReadySnapshots after tombstone = (%d, %v), want (0, nil)", verified, err)
	}

	// 4) Subsequent GC completes removal cleanly, and another normal unpublished snapshot collects end-to-end.
	if report, err = cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{}); err != nil || len(report.Collected) != 1 || report.Collected[0].ID != snapID {
		t.Fatalf("follow-up GC Collect = %+v, %v", report, err)
	}

	snap2ID, snap2Dir := createUnpublishedReadySnapshot(t, cp, sb.ID)
	if report, err = cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{}); err != nil || len(report.Collected) != 1 || report.Collected[0].ID != snap2ID {
		t.Fatalf("normal unpublished GC Collect = %+v, %v", report, err)
	}
	if _, err := os.Stat(snap2Dir); !os.IsNotExist(err) {
		t.Fatalf("unpublished snapshot dir still exists after GC: %v", err)
	}
	var count int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE id=?`, snap2ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("unpublished snapshot row count = (%d, %v), want 0", count, err)
	}
}

func TestGCUnpublishedReadySnapshotSkipsConcurrentPublishOrReference(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		wantPublished int
		mutate        func(ctx context.Context, tx *sql.Tx, snapID, holderSBID string) error
	}{
		{
			name:          "concurrent_publish",
			wantPublished: 1,
			mutate: func(ctx context.Context, tx *sql.Tx, snapID, _ string) error {
				_, err := tx.ExecContext(ctx, `UPDATE snapshots SET published=1 WHERE id=?`, snapID)
				return err
			},
		},
		{
			name:          "concurrent_reference",
			wantPublished: 0,
			mutate: func(ctx context.Context, tx *sql.Tx, snapID, holderSBID string) error {
				_, err := tx.ExecContext(ctx, `UPDATE sandboxes SET state='paused', vm_id='', snapshot_id=? WHERE id=?`, snapID, holderSBID)
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			cp := harness.OpenControlPlane(t, nil)
			sb := claimNoneSandbox(t, cp, cp.Tenant, "")
			holder := claimNoneSandbox(t, cp, cp.Tenant, "")

			// Create blocker snap1 first (state='deleting') so GC scans both snap1 and snap2,
			// removes snap1Dir from disk, and then blocks on our held WriteTx before touching snap2.
			snap1ID, snap1Dir := createUnpublishedReadySnapshot(t, cp, sb.ID)
			if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx, `UPDATE snapshots SET state='deleting', published=0 WHERE id=?`, snap1ID)
				return err
			}); err != nil {
				t.Fatalf("mark blocker snap1 deleting: %v", err)
			}
			snap2ID, snap2Dir := createUnpublishedReadySnapshot(t, cp, sb.ID)

			entered := make(chan struct{})
			proceed := make(chan struct{})
			txDone := make(chan error, 1)
			go func() {
				txDone <- store.WithWriteTx(context.Background(), cp.DB, func(tx *sql.Tx) error {
					close(entered)
					<-proceed
					return tc.mutate(context.Background(), tx, snap2ID, holder.ID)
				})
			}()
			<-entered

			type gcOutcome struct {
				report types.GCReport
				err    error
			}
			gcCh := make(chan gcOutcome, 1)
			go func() {
				rep, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{})
				gcCh <- gcOutcome{
					report: rep,
					err:    err,
				}
			}()

			deadline := time.Now().Add(5 * time.Second)
			for {
				if _, err := os.Stat(snap1Dir); os.IsNotExist(err) {
					break
				}
				if time.Now().After(deadline) {
					close(proceed)
					t.Fatalf("timed out waiting for GC to reach snap1 disk removal")
				}
				time.Sleep(5 * time.Millisecond)
			}

			// Mutate snap2 atomically before releasing WriteTx so GC sees the mutation when tombstoning snap2.
			close(proceed)
			if err := <-txDone; err != nil {
				t.Fatalf("concurrent mutation tx: %v", err)
			}
			out := <-gcCh
			if out.err != nil {
				t.Fatalf("GC Collect: %v", out.err)
			}

			state, pub := readSnapshotStateAndPublished(t, cp.DB, snap2ID)
			if state != "ready" || pub != tc.wantPublished {
				t.Fatalf("snap2 after concurrent %s = (state=%q, published=%d), want (ready, %d)", tc.name, state, pub, tc.wantPublished)
			}
			if _, err := os.Stat(snap2Dir); err != nil {
				t.Fatalf("snap2 directory was deleted despite concurrent %s: %v", tc.name, err)
			}
			if verified, err := sandbox.VerifyReadySnapshots(ctx, cp.DB, cp.App.State.Snapshots()); err != nil || verified != 1 {
				t.Fatalf("VerifyReadySnapshots after concurrent %s = (%d, %v), want (1, nil)", tc.name, verified, err)
			}
		})
	}
}
