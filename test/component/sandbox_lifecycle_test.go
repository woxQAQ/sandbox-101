package component_test

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/egress"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestPauseCheckpointWithoutLaunchAndResumeCleansSleepSnapshot(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()

	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	origVMID := sb.VMID

	// Pause stops and cleans the old VM and transitions sandbox to paused.
	paused, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{})
	if err != nil || paused.State != types.StatePaused || paused.VMID != "" {
		t.Fatalf("pause = %+v, %v", paused, err)
	}
	sleepSnapshotID := sleepSnapshotOf(t, cp, sb.ID)
	if sleepSnapshotID == "" {
		t.Fatal("paused sandbox has no sleep snapshot")
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "vms", origVMID)); !os.IsNotExist(err) {
		t.Fatalf("paused VM directory still exists: %v", err)
	}

	// Checkpoint while paused publishes the sleep snapshot WITHOUT launching a VM.
	launchesBefore := cp.Backend.Count("launch")
	cpPaused := checkpointSandbox(t, cp, sb.ID)
	if cpPaused.SandboxID != sb.ID {
		t.Fatalf("paused checkpoint = %+v", cpPaused)
	}
	if cp.Backend.Count("launch") != launchesBefore {
		t.Fatal("checkpointing a paused sandbox unexpectedly launched a VM")
	}

	// Deleting cpPaused while paused unpublishes it but retains files needed for Resume.
	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", cpPaused.ID); err != nil {
		t.Fatal(err)
	}
	snapDir := filepath.Join(cp.StateDir, "snapshots", cpPaused.ID)
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("snapshot directory deleted while paused sandbox still needs it: %v", err)
	}

	// Resume restores from sleep snapshot and cleans up the unpublished sleep snapshot directory.
	resumed, err := cp.App.Sandbox.Resume(ctx, cp.Tenant, "", sb.ID)
	if err != nil || resumed.State != types.StateRunning || resumed.VMID == "" || resumed.VMID == origVMID {
		t.Fatalf("resume = %+v, %v", resumed, err)
	}
	if _, err := os.Stat(snapDir); !os.IsNotExist(err) {
		t.Fatalf("unpublished sleep snapshot was not cleaned after resume: %v", err)
	}
}

func TestPauseFailurePreservesRunningDataplane(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{types.PolicyModeProxy, types.PolicyModeDirect} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			injectedErr := errors.New("injected pause fault")
			cp, setFault := openLifecycleFaultCP(t, injectedErr)

			sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
				mode:     mode,
				ttl:      300,
				onExpire: types.OnExpireKill,
			})

			for _, point := range []string{"capture.pause", "capture.vm"} {
				setFault(point)
				if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); !errors.Is(err, injectedErr) {
					t.Fatalf("Pause %s %s = %v, want injected error", mode, point, err)
				}
				setFault("")
				assertDataplaneAdmitted(t, cp, sb.ID)
			}

			// UpdateSandboxPaused commit failure must unpause CH, clean up sleep snapshot, and keep dataplane live.
			dropTrigger := installPauseCommitFailTrigger(t, cp.DB)
			if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); err == nil {
				t.Fatalf("expected %s Pause to fail on UpdateSandboxPaused trigger", mode)
			}
			dropTrigger()

			obs, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[sb.VMID])
			if err != nil || !obs.Alive || obs.Paused {
				t.Fatalf("after pause commit failure, VM not alive/unpaused: %+v, %v", obs, err)
			}
			assertNoSnapshotsOnDisk(t, cp.StateDir)
			assertDataplaneAdmitted(t, cp, sb.ID)

			// If Unpause also fails after commit failure on a valid lease, fence fail-closed.
			dropTrigger = installPauseCommitFailTrigger(t, cp.DB)
			cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
				if op == "resume" {
					return errors.New("injected unpause failure")
				}
				return nil
			}
			if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); err == nil {
				t.Fatalf("expected %s Pause commit+unpause failure", mode)
			}
			cp.Backend.Before = nil
			dropTrigger()

			got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
			if err != nil || got.State != types.StateRunning || !got.Fenced {
				t.Fatalf("expected fenced running sandbox after commit+unpause failure, got %+v, %v", got, err)
			}
			if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sb.ID); err == nil {
				t.Fatal("expected AdmitData to reject fenced sandbox after commit+unpause failure")
			}
		})
	}
}

func TestCheckpointClaimDerivesVMAndDeleteCheckpointReclaimsFiles(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()

	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	cpRun := checkpointSandbox(t, cp, sb.ID)
	if cpRun.ID == "" || cpRun.SandboxID != sb.ID {
		t.Fatalf("running checkpoint = %+v", cpRun)
	}
	list, err := cp.App.Catalog.Checkpoints(ctx, cp.Tenant)
	if err != nil || len(list) != 1 || list[0].ID != cpRun.ID {
		t.Fatalf("checkpoints list = %+v, %v", list, err)
	}

	derived, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-from-ckpt", types.ClaimSandboxRequest{
		CheckpointID: cpRun.ID,
	})
	if err != nil || derived.Sandbox.State != types.StateRunning || derived.Sandbox.VMID == sb.VMID {
		t.Fatalf("claim from checkpoint = %+v, %v", derived, err)
	}

	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", cpRun.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "snapshots", cpRun.ID)); !os.IsNotExist(err) {
		t.Fatalf("deleted checkpoint directory still exists: %v", err)
	}
}

func TestCheckpointClaimActivateFailureLeavesSourceRunning(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := openLifecycleRealEgressCP(t, nil)
	sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      300,
		onExpire: types.OnExpireKill,
	})
	ckpt := checkpointSandbox(t, cp, sb.ID)

	cp.Guest.Before = func(op string, res hosttypes.Resource) error {
		if op == "activate" && res.VMID != sb.VMID {
			return errors.New("claim activate failed")
		}
		return nil
	}
	if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-activate-failure", types.ClaimSandboxRequest{
		CheckpointID: ckpt.ID,
	}); err == nil {
		t.Fatal("expected claim from checkpoint to fail when guest activate fails")
	}
	cp.Guest.Before = nil

	got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
	if err != nil || got.State != types.StateRunning || got.Fenced || got.VMID != sb.VMID {
		t.Fatalf("failed claim mutated source sandbox: %+v, %v", got, err)
	}
	assertDataplaneAdmitted(t, cp, sb.ID)
}

func openLifecycleRealEgressCP(t *testing.T, extra func(*application.Options)) *harness.ControlPlane {
	t.Helper()
	return harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.Egress = nil
		opts.EnableEgress = true
		if os.Geteuid() == 0 {
			opts.ConfigureEgress = func(egOpts *egress.Options) {
				egOpts.PrepareSocket = nil
			}
		}
		if extra != nil {
			extra(opts)
		}
	})
}

func openLifecycleFaultCP(t *testing.T, injectedErr error) (*harness.ControlPlane, func(string)) {
	t.Helper()
	var faultPoint atomic.Value
	faultPoint.Store("")
	cp := openLifecycleRealEgressCP(t, func(opts *application.Options) {
		opts.Fault = func(p string) error {
			if faultPoint.Load().(string) == p {
				return injectedErr
			}
			return nil
		}
	})
	return cp, func(point string) {
		faultPoint.Store(point)
	}
}

func policyForLifecycleMode(mode string) types.Policy {
	switch mode {
	case types.PolicyModeNone:
		return types.Policy{
			Mode: types.PolicyModeNone,
		}
	case types.PolicyModeDirect:
		return types.Policy{
			Mode:           types.PolicyModeDirect,
			AllowedCIDRs:   []string{"1.1.1.0/24"},
			MaxConnections: 64,
		}
	default:
		return types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{"example.test"},
		}
	}
}

type policyClaimSpec struct {
	mode      string
	ttl       int64
	onExpire  string
	autoRenew bool
}

func claimSandboxWithPolicy(t *testing.T, cp *harness.ControlPlane, spec policyClaimSpec) types.Sandbox {
	t.Helper()
	delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: spec.ttl,
		OnExpire:   spec.onExpire,
		AutoRenew:  spec.autoRenew,
		Policy:     policyForLifecycleMode(spec.mode),
	})
	if err != nil {
		t.Fatalf("claim %s sandbox: %v", spec.mode, err)
	}
	return delivery.Sandbox
}

func checkpointSandbox(t *testing.T, cp *harness.ControlPlane, sandboxID string) types.Checkpoint {
	t.Helper()
	ckpt, err := cp.App.Sandbox.Checkpoint(t.Context(), cp.Tenant, "", sandboxID, types.CreateCheckpointRequest{})
	if err != nil {
		t.Fatalf("checkpoint %s: %v", sandboxID, err)
	}
	return ckpt
}

func assertDataplaneAdmitted(t *testing.T, cp *harness.ControlPlane, sandboxID string) {
	t.Helper()
	ctx := t.Context()
	admitted, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sandboxID)
	if err != nil {
		t.Fatalf("AdmitData(%s) failed: %v", sandboxID, err)
	}
	if admitted.State != types.StateRunning || admitted.Fenced {
		t.Fatalf("AdmitData(%s) unexpected view: %+v", sandboxID, admitted)
	}
	conn, err := cp.App.Dataplane.Connect(ctx, cp.Tenant, sandboxID)
	if err != nil {
		t.Fatalf("Connect(%s) failed: %v", sandboxID, err)
	}
	_ = conn.Close()
}

func sleepSnapshotOf(t *testing.T, cp *harness.ControlPlane, sandboxID string) string {
	t.Helper()
	var id string
	if err := cp.DB.QueryRowContext(t.Context(), `SELECT snapshot_id FROM sandboxes WHERE id = ?`, sandboxID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func assertNoSnapshotsOnDisk(t *testing.T, stateDir string) {
	t.Helper()
	snaps, err := os.ReadDir(filepath.Join(stateDir, "snapshots"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if len(snaps) != 0 {
		t.Fatalf("unadopted sleep snapshot leaked on disk: %d", len(snaps))
	}
}

func installPauseCommitFailTrigger(t *testing.T, db *store.Database) func() {
	t.Helper()
	ctx := t.Context()
	const createSQL = `CREATE TRIGGER fail_pause_commit
		BEFORE UPDATE OF state ON sandboxes
		WHEN NEW.state = 'paused'
		BEGIN
			SELECT RAISE(ABORT, 'injected pause commit failure');
		END;`
	if _, err := db.ExecContext(ctx, createSQL); err != nil {
		t.Fatalf("create pause commit trigger: %v", err)
	}
	return func() {
		if _, err := db.ExecContext(ctx, `DROP TRIGGER IF EXISTS fail_pause_commit`); err != nil {
			t.Fatalf("drop pause commit trigger: %v", err)
		}
	}
}
