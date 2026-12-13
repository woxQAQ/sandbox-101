package component_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store/sqlite"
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

func orphanReadySnapshot(t *testing.T, cp *harness.ControlPlane, sbID string) (string, string) {
	t.Helper()
	ckpt := checkpointSandbox(t, cp, sbID)
	id := snapshotOf(t, cp.DB, ckpt.ID)
	if _, err := cp.DB.ExecContext(t.Context(), `DELETE FROM checkpoints WHERE id=?`, ckpt.ID); err != nil {
		t.Fatal(err)
	}
	return id, filepath.Join(cp.StateDir, "snapshots", id)
}

func installSnapshotTrigger(t *testing.T, db *sqlite.Database, name, ddl string) func() {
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

func snapshotState(t *testing.T, db *sqlite.Database, snapID string) string {
	t.Helper()
	var state string
	if err := db.QueryRowContext(t.Context(), `SELECT state FROM snapshots WHERE id=?`, snapID).Scan(&state); err != nil {
		t.Fatalf("query snapshot %s: %v", snapID, err)
	}
	return state
}

func assertVerification(t *testing.T, cp *harness.ControlPlane, verified, unreferenced int) {
	t.Helper()
	v, u, err := sandbox.VerifyReadySnapshots(t.Context(), cp.DB, cp.App.State.Snapshots())
	if err != nil || v != verified || u != unreferenced {
		t.Fatalf("VerifyReadySnapshots = (%d, %d, %v), want %d verified and %d unreferenced", v, u, err, verified, unreferenced)
	}
}

func TestGCOrphanReadySnapshotTombstonesBeforeDiskRemoval(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := harness.OpenControlPlane(t, nil)
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	snapID, snapDir := orphanReadySnapshot(t, cp, sb.ID)
	assertVerification(t, cp, 0, 1)
	item := types.GCItem{
		Kind: "snapshot",
		ID:   snapID,
	}
	collectBatch(t, cp, 64, true, item)

	// Mark failure must leave the ready snapshot intact. A failed final DELETE
	// instead leaves a tombstone that survives restart even after disk removal.
	for _, fault := range []struct {
		event string
		state string
	}{
		{"UPDATE OF state", "ready"},
		{"DELETE", "deleting"},
	} {
		drop := installSnapshotTrigger(t, cp.DB, "fail_gc", `CREATE TRIGGER fail_gc BEFORE `+fault.event+` ON snapshots
			BEGIN SELECT RAISE(ABORT, 'injected GC failure'); END`)
		report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{})
		drop()
		if err != nil {
			t.Fatal(err)
		}
		assertGCItems(t, report.Candidates, item)
		assertGCItems(t, report.Collected)
		assertGCItems(t, report.Deferred, item)
		if state := snapshotState(t, cp.DB, snapID); state != fault.state || report.Deferred[0].Reason == "" {
			t.Fatalf("after failed %s state=%s, report=%+v", fault.event, state, report)
		}
		_, err = os.Stat(snapDir)
		if (fault.state == "ready" && err != nil) || (fault.state == "deleting" && !os.IsNotExist(err)) {
			t.Fatalf("after failed %s snapshot stat = %v", fault.event, err)
		}
	}
	assertVerification(t, cp, 0, 0)
	cp.Reopen(t, nil)
	if state := snapshotState(t, cp.DB, snapID); state != "deleting" {
		t.Fatalf("state after restart = %q, want deleting", state)
	}
	collectBatch(t, cp, 64, false, item)
	collectBatch(t, cp, 64, false)
}

func TestGCRechecksReferencesAfterCandidateScan(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		mutation string
	}{
		{"checkpoint", `INSERT INTO checkpoints(id,tenant_id,source_sandbox_id,snapshot_id,created_at)
			SELECT 'ckpt-restored',tenant_id,(SELECT id FROM sandboxes),id,created_at FROM snapshots`},
		{"paused", `UPDATE sandboxes SET state='paused', vm_id='', suspended_snapshot_id=(SELECT id FROM snapshots)`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cp := harness.OpenControlPlane(t, nil)
			sb := claimNoneSandbox(t, cp, cp.Tenant, "")
			first, _ := orphanReadySnapshot(t, cp, sb.ID)
			second, dir := orphanReadySnapshot(t, cp, sb.ID)
			// The first deletion commits a new reference after both candidates were scanned.
			drop := installSnapshotTrigger(t, cp.DB, "restore_reference", `CREATE TRIGGER restore_reference
				AFTER DELETE ON snapshots BEGIN `+tc.mutation+`; END`)
			report, err := cp.App.GC.Collect(t.Context(), cp.Root, types.GCOptions{})
			drop()
			if err != nil {
				t.Fatal(err)
			}
			a := types.GCItem{
				Kind: "snapshot",
				ID:   first,
			}
			b := types.GCItem{
				Kind: "snapshot",
				ID:   second,
			}
			assertGCItems(t, report.Candidates, a, b)
			assertGCItems(t, report.Collected, a)
			assertGCItems(t, report.Deferred, b)
			if report.Deferred[0].Reason == "" || snapshotState(t, cp.DB, second) != "ready" {
				t.Fatalf("unexpected deferred snapshot: %+v", report)
			}
			if _, err := os.Stat(dir); err != nil {
				t.Fatal(err)
			}
			assertVerification(t, cp, 1, 0)
		})
	}
}
