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
	paused, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID)
	if err != nil || paused.State != types.StatePaused || paused.VMID != "" || paused.SnapshotID == "" {
		t.Fatalf("pause = %+v, %v", paused, err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "vms", origVMID)); !os.IsNotExist(err) {
		t.Fatalf("paused VM directory still exists: %v", err)
	}

	// Checkpoint while paused publishes the sleep snapshot WITHOUT launching a VM.
	launchesBefore := cp.Backend.Count("launch")
	cpPaused := checkpointSandbox(t, cp, sb.ID)
	if cpPaused.ID != paused.SnapshotID {
		t.Fatalf("paused checkpoint = %+v, want snapshot %s", cpPaused, paused.SnapshotID)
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
				if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID); !errors.Is(err, injectedErr) {
					t.Fatalf("Pause %s %s = %v, want injected error", mode, point, err)
				}
				setFault("")
				assertDataplaneAdmitted(t, cp, sb.ID)
			}

			// UpdateSandboxPaused commit failure must unpause CH, clean up sleep snapshot, and keep dataplane live.
			dropTrigger := installPauseCommitFailTrigger(t, cp.DB)
			if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID); err == nil {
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
			if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID); err == nil {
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

func TestRollbackReplacesVMAndDeleteCheckpointReclaimsFiles(t *testing.T) {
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

	rolled, err := cp.App.Sandbox.Rollback(ctx, cp.Tenant, "", types.Command{
		SandboxID:    sb.ID,
		CheckpointID: cpRun.ID,
	})
	if err != nil || rolled.State != types.StateRunning || rolled.VMID == sb.VMID {
		t.Fatalf("rollback = %+v, %v", rolled, err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "vms", sb.VMID)); !os.IsNotExist(err) {
		t.Fatalf("pre-rollback VM directory still exists: %v", err)
	}

	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", cpRun.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "snapshots", cpRun.ID)); !os.IsNotExist(err) {
		t.Fatalf("deleted checkpoint directory still exists: %v", err)
	}
}

func TestRollbackCandidateActivateFailureRestoresOldVM(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{types.PolicyModeProxy, types.PolicyModeDirect} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			cp := openLifecycleRealEgressCP(t, nil)
			sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
				mode:     mode,
				ttl:      300,
				onExpire: types.OnExpireKill,
			})
			ckpt := checkpointSandbox(t, cp, sb.ID)

			cp.Guest.Before = func(op string, res hosttypes.Resource) error {
				if op == "activate" && res.VMID != sb.VMID {
					return errors.New("candidate activate failed")
				}
				return nil
			}
			if _, err := cp.App.Sandbox.Rollback(ctx, cp.Tenant, "", types.Command{
				SandboxID:    sb.ID,
				CheckpointID: ckpt.ID,
			}); err == nil {
				t.Fatalf("expected %s rollback candidate activation failure", mode)
			}
			cp.Guest.Before = nil

			got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
			if err != nil || got.State != types.StateRunning || got.Fenced {
				t.Fatalf("unexpected sandbox state after %s rollback recovery: %+v, %v", mode, got, err)
			}
			if got.VMID != sb.VMID || got.ConfigRevision != sb.ConfigRevision {
				t.Fatalf("rollback recovery mutated VM or revision: got=(%s,%d) want=(%s,%d)", got.VMID, got.ConfigRevision, sb.VMID, sb.ConfigRevision)
			}
			assertDataplaneAdmitted(t, cp, sb.ID)
		})
	}
}

func TestRollbackDirectPartialRevokeRestoresOldVM(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := openLifecycleRealEgressCP(t, nil)
	sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      300,
		onExpire: types.OnExpireKill,
	})
	ckpt := checkpointSandbox(t, cp, sb.ID)

	var failedOnce atomic.Bool
	cp.Backend.Before = func(op string, res hosttypes.Resource) error {
		if op == "revoke_policy" && res.VMID == sb.VMID && failedOnce.CompareAndSwap(false, true) {
			return errors.New("nftables revoke failed after NIC down")
		}
		return nil
	}
	if _, err := cp.App.Sandbox.Rollback(ctx, cp.Tenant, "", types.Command{
		SandboxID:    sb.ID,
		CheckpointID: ckpt.ID,
	}); err == nil {
		t.Fatal("expected direct rollback partial revoke failure")
	}
	cp.Backend.Before = nil
	if !failedOnce.Load() {
		t.Fatal("revoke_policy hook never fired during direct rollback")
	}

	got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
	if err != nil || got.Fenced || got.ConfigRevision != sb.ConfigRevision {
		t.Fatalf("direct partial revoke recovery left bad state: %+v, %v", got, err)
	}
	assertDataplaneAdmitted(t, cp, sb.ID)
}

func TestRollbackProxyPartialRevokeRestoresOldVM(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := harness.OpenControlPlane(t, nil)
	sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:     types.PolicyModeProxy,
		ttl:      300,
		onExpire: types.OnExpireKill,
	})
	ckpt := checkpointSandbox(t, cp, sb.ID)

	var failedOnce atomic.Bool
	cp.Egress.Before = func(op string) error {
		if op == "revoke" && failedOnce.CompareAndSwap(false, true) {
			cp.Egress.Mu.Lock()
			delete(cp.Egress.Binds, sb.ID)
			delete(cp.Egress.Bindings, sb.ID)
			cp.Egress.Mu.Unlock()
			return errors.New("proxy revoke partially failed")
		}
		return nil
	}
	if _, err := cp.App.Sandbox.Rollback(ctx, cp.Tenant, "", types.Command{
		SandboxID:    sb.ID,
		CheckpointID: ckpt.ID,
	}); err == nil {
		t.Fatal("expected proxy rollback revoke failure")
	}
	cp.Egress.Before = nil
	cp.Egress.Mu.Lock()
	_, rebound := cp.Egress.Binds[sb.ID]
	cp.Egress.Mu.Unlock()
	if !rebound {
		t.Fatal("expected proxy egress binding to be restored after partial revoke failure")
	}
	assertDataplaneAdmitted(t, cp, sb.ID)
}

func TestRollbackRestoreFailureFencesSandbox(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := openLifecycleRealEgressCP(t, nil)
	sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      300,
		onExpire: types.OnExpireKill,
	})
	ckpt := checkpointSandbox(t, cp, sb.ID)

	cp.Guest.Before = func(op string, _ hosttypes.Resource) error {
		if op == "activate" {
			return errors.New("guest activate failed for both candidate and restore")
		}
		return nil
	}
	if _, err := cp.App.Sandbox.Rollback(ctx, cp.Tenant, "", types.Command{
		SandboxID:    sb.ID,
		CheckpointID: ckpt.ID,
	}); err == nil {
		t.Fatal("expected rollback failure")
	}
	cp.Guest.Before = nil

	got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
	if err != nil || got.State != types.StateRunning || !got.Fenced {
		t.Fatalf("expected fenced=true when oldVM restore fails, got %+v, %v", got, err)
	}
	if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sb.ID); err == nil {
		t.Fatal("expected AdmitData to reject fenced sandbox")
	}
}

func TestRollbackExpiredFailureStaysRevokedAndUnfenced(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := openLifecycleRealEgressCP(t, nil)
	sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      1,
		onExpire: types.OnExpirePause,
	})
	ckpt := checkpointSandbox(t, cp, sb.ID)
	time.Sleep(1100 * time.Millisecond)

	cp.Guest.Before = func(op string, res hosttypes.Resource) error {
		if op == "activate" && res.VMID != sb.VMID {
			return errors.New("candidate activate failed after lease expiry")
		}
		return nil
	}
	if _, err := cp.App.Sandbox.Rollback(ctx, cp.Tenant, "", types.Command{
		SandboxID:    sb.ID,
		CheckpointID: ckpt.ID,
	}); err == nil {
		t.Fatal("expected rollback failure on expired sandbox")
	}
	cp.Guest.Before = nil

	got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
	if err != nil || got.State != types.StateRunning || got.Fenced {
		t.Fatalf("expired rollback failure must stay running and unfenced: %+v, %v", got, err)
	}
	obs, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[sb.VMID])
	if err != nil || obs.Network {
		t.Fatalf("expired rollback failure must keep direct NIC revoked: %+v, %v", obs, err)
	}
	if bound, ok := cp.App.Options.Egress.Binding(sb.ID); ok {
		t.Fatalf("expired rollback failure kept egress binding: %+v", bound)
	}
	if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
		t.Fatalf("ExpireLeases after expired rollback failure = %v", err)
	}
	paused, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
	if err != nil || paused.State != types.StatePaused {
		t.Fatalf("expected ExpireLeases to pause sandbox cleanly, got %+v, %v", paused, err)
	}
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
	delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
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
	ckpt, err := cp.App.Sandbox.Checkpoint(t.Context(), cp.Tenant, "", types.Command{
		SandboxID: sandboxID,
	})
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
