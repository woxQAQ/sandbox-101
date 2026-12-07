package component_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestPauseCheckpointWithoutLaunchAndResumeCleansSleepSnapshot(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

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
	cpPaused, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID)
	if err != nil || cpPaused.ID != paused.SnapshotID {
		t.Fatalf("paused checkpoint = %+v, %v", cpPaused, err)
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

func TestRollbackReplacesVMAndDeleteCheckpointReclaimsFiles(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	cpRun, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID)
	if err != nil || cpRun.ID == "" || cpRun.SandboxID != sb.ID {
		t.Fatalf("running checkpoint = %+v, %v", cpRun, err)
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

func TestForkBatchCreatesIndependentBranchesAndCleansEphemeralSnapshot(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	forked, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "", types.Command{
		SandboxID:  source.ID,
		Count:      3,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		Env: map[string]string{
			"BRANCH": "yes",
		},
	})
	if err != nil || len(forked.Sandboxes) != 3 || len(forked.Tokens) != 3 {
		t.Fatalf("fork 3 = %+v, %v", forked, err)
	}
	for _, b := range forked.Sandboxes {
		if b.State != types.StateRunning || b.ProvisionSource != "fork" || forked.Tokens[b.ID] == "" {
			t.Fatalf("invalid forked branch: %+v", b)
		}
	}

	snaps, err := os.ReadDir(filepath.Join(cp.StateDir, "snapshots"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if len(snaps) != 0 {
		t.Fatalf("ephemeral fork snapshot leaked on disk: %d entries", len(snaps))
	}
}

func TestForkPartialFailureCleansUpLaunchedBranches(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", source.ID)
	if err != nil {
		t.Fatal(err)
	}

	cloneLaunches := 0
	cp.Backend.Before = func(name string, _ hosttypes.Resource) error {
		if name == "launch" {
			cloneLaunches++
			if cloneLaunches == 2 {
				return errors.New("injected branch-2 launch failure")
			}
		}
		return nil
	}
	if _, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "", types.Command{
		CheckpointID: shot.ID,
		Count:        3,
		TTLSeconds:   60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}); err == nil {
		t.Fatal("expected partial fork failure")
	}
	cp.Backend.Before = nil

	all, err := cp.App.Catalog.List(ctx, cp.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	runningCount := 0
	for _, sb := range all {
		if sb.State == types.StateRunning {
			runningCount++
		}
	}
	if runningCount != 1 {
		t.Fatalf("running sandboxes after failed fork = %d, want 1 (source only)", runningCount)
	}
}

func TestLeaseReaperAppliesOnExpirePoliciesAndGuardsDeadline(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	killSB, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 1,
		OnExpire:   types.OnExpireKill,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	pauseSB, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 1,
		OnExpire:   types.OnExpirePause,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", types.Command{
		SandboxID:     killSB.Sandbox.ID,
		LeaseDeadline: killSB.Sandbox.Deadline.Add(time.Minute),
	}); !errors.Is(err, sandbox.ErrConflict) {
		t.Fatalf("mismatched LeaseDeadline release returned %v, want sandbox.ErrConflict", err)
	}

	time.Sleep(1100 * time.Millisecond)
	if err := cp.App.Sandbox.ReapExpired(ctx); err != nil {
		t.Fatal(err)
	}

	gotKill, err := cp.App.Catalog.Get(ctx, cp.Tenant, killSB.Sandbox.ID)
	if err != nil || gotKill.State != types.StateTerminated {
		t.Fatalf("expired kill sandbox = %+v, %v", gotKill, err)
	}
	gotPause, err := cp.App.Catalog.Get(ctx, cp.Tenant, pauseSB.Sandbox.ID)
	if err != nil || gotPause.State != types.StatePaused {
		t.Fatalf("expired pause sandbox = %+v, %v", gotPause, err)
	}
}

func TestStartupReconciliationAdoptsLiveFailsDeadAndPreservesUnknown(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	liveSB := claimNoneSandbox(t, cp, cp.Tenant, "")
	deadSB := claimNoneSandbox(t, cp, cp.Tenant, "")

	// Simulate deadSB's VMM exiting while daemon was down.
	cp.Backend.Mu.Lock()
	cp.Backend.Observations[deadSB.VMID] = hosttypes.Observation{}
	cp.Backend.Mu.Unlock()

	cp.Reopen(t, nil)

	liveAfter, err := cp.App.Catalog.Get(ctx, cp.Tenant, liveSB.ID)
	if err != nil || liveAfter.State != types.StateRunning {
		t.Fatalf("live sandbox after restart = %+v, %v", liveAfter, err)
	}
	deadAfter, err := cp.App.Catalog.Get(ctx, cp.Tenant, deadSB.ID)
	if err != nil || deadAfter.State != types.StateFailed {
		t.Fatalf("dead sandbox after restart = %+v, %v", deadAfter, err)
	}

	// StatusUncertain preserves VM without killing or deleting its directory.
	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = errs.NewUncertain("test.inspect.uncertain")
	cp.Backend.Mu.Unlock()
	cp.Reopen(t, nil)
	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = nil
	cp.Backend.Mu.Unlock()

	unknownAfter, err := cp.App.Catalog.Get(ctx, cp.Tenant, liveSB.ID)
	if err != nil || unknownAfter.State != types.StateRunning {
		t.Fatalf("ErrUnknown startup unexpectedly altered sandbox: %+v, %v", unknownAfter, err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "vms", liveSB.VMID)); err != nil {
		t.Fatalf("ErrUnknown startup deleted VM directory: %v", err)
	}
}
