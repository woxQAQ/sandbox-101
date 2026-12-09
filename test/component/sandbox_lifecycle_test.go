package component_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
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
	cpPaused, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: sb.ID,
	})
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
	cpRun, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: sb.ID,
	})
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
	shot, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: source.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

	var cloneLaunches atomic.Int32
	injectedErr := errors.New("injected branch-2 launch failure")
	cp.Backend.Before = func(name string, _ hosttypes.Resource) error {
		if name == "launch" && cloneLaunches.Add(1) == 2 {
			return injectedErr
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
	}); !errors.Is(err, injectedErr) {
		t.Fatalf("partial fork failure = %v, want %v", err, injectedErr)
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

func TestForkRunsConcurrentlyUnderNodeWideLimitAndCommitsAtomically(t *testing.T) {
	t.Parallel()
	const forkLimit = 3
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.ForkConcurrency = forkLimit
		opts.MaxMemoryMiB = 16384
		opts.MaxVCPUs = 64
	})
	ctx := context.Background()
	if _, err := cp.App.Tenants.PutTenant(ctx, cp.Root, types.Tenant{
		ID:            "tenant",
		Token:         harness.TenantToken,
		MaxSandboxes:  32,
		MaxStorageMiB: 16384,
	}); err != nil {
		t.Fatal(err)
	}

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: source.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		active      atomic.Int32
		peak        atomic.Int32
		started     atomic.Int32
		gateOnce    sync.Once
		reachedGate = make(chan struct{})
		releaseGate = make(chan struct{})
	)
	cp.Backend.Before = func(name string, _ hosttypes.Resource) error {
		if name != "launch" {
			return nil
		}
		cur := active.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer active.Add(-1)

		if started.Add(1) == forkLimit {
			gateOnce.Do(func() {
				close(reachedGate)
			})
		}
		<-releaseGate
		return nil
	}

	// Run two concurrent Fork calls (5 + 5 = 10 branches) to verify the node-wide
	// semaphore caps total parallel startups across simultaneous requests.
	type forkOutcome struct {
		delivery types.ForkDelivery
		err      error
	}
	outcomes := make([]forkOutcome, 2)
	var wg sync.WaitGroup
	for idx := range outcomes {
		wg.Go(func() {
			del, forkErr := cp.App.Sandbox.Fork(ctx, cp.Tenant, "", types.Command{
				CheckpointID: shot.ID,
				Count:        5,
				TTLSeconds:   60,
				Policy: types.Policy{
					Mode: types.PolicyModeNone,
				},
			})
			outcomes[idx] = forkOutcome{
				delivery: del,
				err:      forkErr,
			}
		})
	}

	select {
	case <-reachedGate:
	case <-time.After(5 * time.Second):
		close(releaseGate)
		t.Fatal("timed out waiting for concurrent fork workers to fill semaphore")
	}

	// While branches are still launching, none may become externally visible as running.
	midList, err := cp.App.Catalog.List(ctx, cp.Tenant)
	if err != nil {
		close(releaseGate)
		t.Fatal(err)
	}
	midRunning := 0
	for _, sb := range midList {
		if sb.State == types.StateRunning {
			midRunning++
		}
	}
	if midRunning != 1 {
		close(releaseGate)
		t.Fatalf("running sandboxes mid-fork = %d, want 1 (source only)", midRunning)
	}

	close(releaseGate)
	wg.Wait()
	cp.Backend.Before = nil

	if got := peak.Load(); got != forkLimit {
		t.Fatalf("peak concurrent fork launches = %d, want %d", got, forkLimit)
	}
	seenIDs := map[string]bool{}
	for idx, out := range outcomes {
		if out.err != nil {
			t.Fatalf("fork[%d] failed: %v", idx, out.err)
		}
		if len(out.delivery.Sandboxes) != 5 || len(out.delivery.Tokens) != 5 {
			t.Fatalf("fork[%d] counts = (%d, %d), want (5, 5)", idx, len(out.delivery.Sandboxes), len(out.delivery.Tokens))
		}
		for _, sb := range out.delivery.Sandboxes {
			if sb.State != types.StateRunning || out.delivery.Tokens[sb.ID] == "" {
				t.Fatalf("fork[%d] invalid sandbox: %+v", idx, sb)
			}
			if seenIDs[sb.ID] {
				t.Fatalf("duplicate forked sandbox id %s", sb.ID)
			}
			seenIDs[sb.ID] = true
		}
	}
}

func TestForkFailureCancelsQueuedWaitsForInFlightAndRollsBackDirectBindings(t *testing.T) {
	t.Parallel()
	const forkLimit = 3
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.ForkConcurrency = forkLimit
		opts.MaxMemoryMiB = 16384
		opts.MaxVCPUs = 64
	})
	ctx := context.Background()

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: source.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		launches         atomic.Int32
		inFlight         atomic.Int32
		racedCleanup     atomic.Bool
		branch1VM        atomic.Value
		branch1NetCalls  atomic.Int32
		branch1Activated = make(chan struct{})
		branch1ActOnce   sync.Once
		branch2In        = make(chan struct{})
		branch2Once      sync.Once
		releaseHeld      = make(chan struct{})
		branch3Failed    = errors.New("injected concurrent branch-3 failure")
	)
	cp.Backend.Before = func(name string, res hosttypes.Resource) error {
		switch name {
		case "launch":
			n := launches.Add(1)
			inFlight.Add(1)
			defer inFlight.Add(-1)
			switch n {
			case 1:
				branch1VM.Store(res.VMID)
				return nil
			case 2:
				branch2Once.Do(func() {
					close(branch2In)
				})
				<-releaseHeld
				return nil
			case 3:
				<-branch1Activated
				<-branch2In
				time.AfterFunc(20*time.Millisecond, func() {
					close(releaseHeld)
				})
				return branch3Failed
			}
		case "network":
			// Branch 1's 3rd SetNetworkEnabled call is Step 5 (enable direct NIC),
			// after InstallNetworkPolicy and egress.Bind have already succeeded.
			if vmID, ok := branch1VM.Load().(string); ok && res.VMID == vmID && branch1NetCalls.Add(1) == 3 {
				inFlight.Add(1)
				defer inFlight.Add(-1)
				branch1ActOnce.Do(func() {
					close(branch1Activated)
				})
				<-releaseHeld
			}
		case "stop", "remove":
			if inFlight.Load() > 0 {
				racedCleanup.Store(true)
			}
		}
		return nil
	}

	_, err = cp.App.Sandbox.Fork(ctx, cp.Tenant, "", types.Command{
		CheckpointID: shot.ID,
		Count:        8,
		TTLSeconds:   60,
		Policy: types.Policy{
			Mode:           types.PolicyModeDirect,
			AllowedCIDRs:   []string{"1.1.1.0/24"},
			MaxConnections: 64,
		},
	})
	cp.Backend.Before = nil
	if !errors.Is(err, branch3Failed) {
		t.Fatalf("fork error = %v, want %v", err, branch3Failed)
	}
	if racedCleanup.Load() {
		t.Fatal("rollback started cleanup while a fork worker was still in flight")
	}
	if got := launches.Load(); got != forkLimit {
		t.Fatalf("launches before cancellation = %d, want %d (queued branches must not start)", got, forkLimit)
	}

	cp.Backend.PolicyMu.Lock()
	leakedPolicies := len(cp.Backend.InstalledPolicy)
	cp.Backend.PolicyMu.Unlock()
	if leakedPolicies != 0 {
		t.Fatalf("direct policies leaked after fork rollback: %d", leakedPolicies)
	}
	cp.Egress.Mu.Lock()
	leakedBinds := len(cp.Egress.Binds)
	cp.Egress.Mu.Unlock()
	if leakedBinds != 0 {
		t.Fatalf("egress bindings leaked after fork rollback: %d", leakedBinds)
	}

	all, err := cp.App.Catalog.List(ctx, cp.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	for _, sb := range all {
		if sb.ID == source.ID {
			continue
		}
		if sb.State != types.StateTerminated {
			t.Fatalf("rolled-back branch %s state = %s, want terminated", sb.ID, sb.State)
		}
	}
	vmEntries, err := os.ReadDir(filepath.Join(cp.StateDir, "vms"))
	if err != nil {
		t.Fatal(err)
	}
	if len(vmEntries) != 1 || vmEntries[0].Name() != source.VMID {
		t.Fatalf("leaked VM directories after fork rollback: %v (want only %s)", vmEntries, source.VMID)
	}
}

func TestForkCommitUnifiedDeadlineAndDeferredDirectGCRetry(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	// 1. Successful batch fork assigns an identical commit-time Deadline to all branches.
	src := claimNoneSandbox(t, cp, cp.Tenant, "src-direct")
	shot, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "shot-direct", types.Command{
		SandboxID: src.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	var bootIdx atomic.Int32
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "boot" && bootIdx.Add(1) == 1 {
			time.Sleep(40 * time.Millisecond)
		}
		return nil
	}
	forked, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "fork-unified-deadline", types.Command{
		CheckpointID: shot.ID,
		Count:        2,
		TTLSeconds:   600,
		Policy: types.Policy{
			Mode:           types.PolicyModeDirect,
			AllowedCIDRs:   []string{"1.1.1.0/24"},
			MaxConnections: 64,
		},
	})
	cp.Backend.Before = nil
	if err != nil || len(forked.Sandboxes) != 2 {
		t.Fatalf("batch fork = %+v, %v", forked, err)
	}
	if !forked.Sandboxes[0].Deadline.Equal(forked.Sandboxes[1].Deadline) {
		t.Fatalf("expected identical commit-time deadlines across batch branches: %v vs %v",
			forked.Sandboxes[0].Deadline, forked.Sandboxes[1].Deadline)
	}

	// 2. Failed direct fork whose immediate cleanupVM fails before policy teardown must
	// persist network_mode='direct' so deferred GC retry still revokes direct policies.
	var (
		branch1ReadyOnce sync.Once
		branch1Ready     = make(chan struct{})
		prepareCalls     atomic.Int32
		branch1NetCalls  atomic.Int32
		branch1PolicyVM  atomic.Value
		blockInspect     atomic.Bool
	)
	blockInspect.Store(true)
	cp.Backend.Before = func(op string, r hosttypes.Resource) error {
		switch op {
		case "prepare":
			n := prepareCalls.Add(1)
			if n == 1 {
				branch1PolicyVM.Store(r.VMID)
				return nil
			}
			if n == 2 {
				<-branch1Ready
				return errors.New("branch 2 prepare failed")
			}
		case "network":
			// 3rd SetNetworkEnabled call on branch 1 runs right after InstallNetworkPolicy.
			if vmID, ok := branch1PolicyVM.Load().(string); ok && r.VMID == vmID && branch1NetCalls.Add(1) == 3 {
				branch1ReadyOnce.Do(func() {
					close(branch1Ready)
				})
			}
		case "inspect":
			if blockInspect.Load() {
				return errs.NewUncertain("test.rollback.inspect_uncertain")
			}
		}
		return nil
	}
	if _, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "fork-direct-gc-retry", types.Command{
		CheckpointID: shot.ID,
		Count:        2,
		TTLSeconds:   600,
		Policy: types.Policy{
			Mode:           types.PolicyModeDirect,
			AllowedCIDRs:   []string{"1.1.1.0/24"},
			MaxConnections: 64,
		},
	}); err == nil {
		t.Fatal("expected second fork to fail and roll back")
	}

	deferredVMID, _ := branch1PolicyVM.Load().(string)
	if deferredVMID == "" {
		t.Fatal("expected branch 1 to install direct policy before rollback")
	}
	cp.Backend.PolicyMu.Lock()
	_, stillInstalled := cp.Backend.InstalledPolicy[deferredVMID]
	cp.Backend.PolicyMu.Unlock()
	if !stillInstalled {
		t.Fatalf("expected direct policy for %s to remain installed while rollback inspect failed", deferredVMID)
	}

	// Unblock inspect and run GC; verify deferred direct branch VM has its policy revoked.
	blockInspect.Store(false)
	cp.Backend.Before = nil
	report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 32,
	})
	if err != nil {
		t.Fatalf("GC Collect after deferred direct fork rollback = %v", err)
	}
	if len(report.Collected) != 2 {
		t.Fatalf("expected GC to collect both deferred fork branch VMs, got %+v", report)
	}
	cp.Backend.PolicyMu.Lock()
	if _, leaked := cp.Backend.InstalledPolicy[deferredVMID]; leaked {
		cp.Backend.PolicyMu.Unlock()
		t.Fatalf("direct policy leaked for rolled-back fork VM %s after GC retry", deferredVMID)
	}
	cp.Backend.PolicyMu.Unlock()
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
	if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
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

func policyForLifecycleMode(mode string) types.Policy {
	if mode == types.PolicyModeDirect {
		return types.Policy{
			Mode:           types.PolicyModeDirect,
			AllowedCIDRs:   []string{"1.1.1.0/24"},
			MaxConnections: 64,
		}
	}
	return types.Policy{
		Mode:         types.PolicyModeProxy,
		AllowedHosts: []string{"example.test"},
	}
}

type policyClaimSpec struct {
	mode      string
	ttl       int64
	onExpire  string
	autoRenew bool
}

func claimSandboxWithPolicy(t *testing.T, ctx context.Context, cp *harness.ControlPlane, spec policyClaimSpec) types.Sandbox {
	t.Helper()
	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.Command{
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

func assertDataplaneAdmitted(t *testing.T, ctx context.Context, cp *harness.ControlPlane, sandboxID string) {
	t.Helper()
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

func installPauseCommitFailTrigger(t *testing.T, db *store.Database) func() {
	t.Helper()
	ctx := context.Background()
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

func TestPauseFailurePreservesRunningDataplane(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{types.PolicyModeProxy, types.PolicyModeDirect} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			var faultPoint atomic.Value
			faultPoint.Store("")
			injectedErr := errors.New("injected pause fault")

			cp := openLifecycleRealEgressCP(t, func(opts *application.Options) {
				opts.Fault = func(p string) error {
					if faultPoint.Load().(string) == p {
						return injectedErr
					}
					return nil
				}
			})
			sb := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
				mode:     mode,
				ttl:      300,
				onExpire: types.OnExpireKill,
			})

			for _, point := range []string{"capture.pause", "capture.vm"} {
				faultPoint.Store(point)
				if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID); !errors.Is(err, injectedErr) {
					t.Fatalf("Pause %s %s = %v, want injected error", mode, point, err)
				}
				faultPoint.Store("")
				assertDataplaneAdmitted(t, ctx, cp, sb.ID)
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
			snaps, err := os.ReadDir(filepath.Join(cp.StateDir, "snapshots"))
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if len(snaps) != 0 {
				t.Fatalf("unadopted sleep snapshot leaked after pause commit failure: %d", len(snaps))
			}
			assertDataplaneAdmitted(t, ctx, cp, sb.ID)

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

func TestRollbackCandidateActivateFailureRestoresOldVM(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{types.PolicyModeProxy, types.PolicyModeDirect} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			cp := openLifecycleRealEgressCP(t, nil)
			sb := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
				mode:     mode,
				ttl:      300,
				onExpire: types.OnExpireKill,
			})
			ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
				SandboxID: sb.ID,
			})
			if err != nil {
				t.Fatal(err)
			}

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
			assertDataplaneAdmitted(t, ctx, cp, sb.ID)
		})
	}
}

func TestRollbackDirectPartialRevokeRestoresOldVM(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := openLifecycleRealEgressCP(t, nil)
	sb := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      300,
		onExpire: types.OnExpireKill,
	})
	ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: sb.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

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
	assertDataplaneAdmitted(t, ctx, cp, sb.ID)
}

func TestRollbackProxyPartialRevokeRestoresOldVM(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := harness.OpenControlPlane(t, nil)
	sb := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
		mode:     types.PolicyModeProxy,
		ttl:      300,
		onExpire: types.OnExpireKill,
	})
	ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: sb.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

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
	assertDataplaneAdmitted(t, ctx, cp, sb.ID)
}

func TestRollbackRestoreFailureFencesSandbox(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := openLifecycleRealEgressCP(t, nil)
	sb := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      300,
		onExpire: types.OnExpireKill,
	})
	ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: sb.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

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
	ctx := context.Background()
	cp := openLifecycleRealEgressCP(t, nil)
	sb := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      1,
		onExpire: types.OnExpirePause,
	})
	ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", types.Command{
		SandboxID: sb.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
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

func TestExpireLeasesPauseFailureLeavesUnfencedAndRetriesCleanly(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{types.PolicyModeProxy, types.PolicyModeDirect} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			var faultPoint atomic.Value
			faultPoint.Store("")
			injectedErr := errors.New("injected expire pause fault")

			cp := openLifecycleRealEgressCP(t, func(opts *application.Options) {
				opts.Fault = func(p string) error {
					if faultPoint.Load().(string) == p {
						return injectedErr
					}
					return nil
				}
			})
			sb := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
				mode:     mode,
				ttl:      1,
				onExpire: types.OnExpirePause,
			})
			time.Sleep(1100 * time.Millisecond)
			activationsBefore := len(cp.Guest.Activations)

			// 1) capture.vm failure during ExpireLeases must not fence or re-activate egress.
			faultPoint.Store("capture.vm")
			if err := cp.App.Sandbox.ExpireLeases(ctx); !errors.Is(err, injectedErr) {
				t.Fatalf("ExpireLeases capture.vm %s = %v, want injected error", mode, err)
			}
			faultPoint.Store("")
			got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
			if err != nil || got.State != types.StateRunning || got.Fenced || len(cp.Guest.Activations) != activationsBefore {
				t.Fatalf("after ExpireLeases capture.vm failure: %+v, activations=%d, %v", got, len(cp.Guest.Activations), err)
			}

			// 2) UpdateSandboxPaused + Unpause failure on expired lease must still not fence.
			dropTrigger := installPauseCommitFailTrigger(t, cp.DB)
			cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
				if op == "resume" {
					return errors.New("injected expired unpause failure")
				}
				return nil
			}
			if err := cp.App.Sandbox.ExpireLeases(ctx); err == nil {
				t.Fatalf("expected ExpireLeases %s commit+unpause failure", mode)
			}
			cp.Backend.Before = nil
			dropTrigger()
			got, err = cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
			if err != nil || got.State != types.StateRunning || got.Fenced || len(cp.Guest.Activations) != activationsBefore {
				t.Fatalf("expired commit+unpause failure must not fence or re-activate: %+v, %v", got, err)
			}
			assertNoSnapshotsOnDisk(t, cp.StateDir)

			// 3) Subsequent ExpireLeases retry succeeds cleanly and revokes egress.
			if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
				t.Fatalf("ExpireLeases retry %s = %v", mode, err)
			}
			paused, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
			if bound, ok := cp.App.Options.Egress.Binding(sb.ID); err != nil || paused.State != types.StatePaused || ok {
				t.Fatalf("expected paused sandbox with revoked binding after ExpireLeases retry: %+v, binding=%+v (ok=%v), %v", paused, bound, ok, err)
			}
		})
	}
}

func holdWriteTx(t *testing.T, db *store.Database) func() {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- store.WithWriteTx(context.Background(), db, func(_ *sql.Tx) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	return func() {
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("holdWriteTx: %v", err)
		}
	}
}

func assertExplicitPauseWorks(t *testing.T, ctx context.Context, cp *harness.ControlPlane, sandboxID string) {
	t.Helper()
	paused, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sandboxID)
	if err != nil || paused.State != types.StatePaused {
		t.Fatalf("explicit Pause(%s) = %+v, %v", sandboxID, paused, err)
	}
}

func runExpirePauseConcurrentRenewRace(t *testing.T, autoRenew bool) {
	t.Helper()
	ctx := context.Background()
	cp := openLifecycleRealEgressCP(t, nil)

	blocker := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      1,
		onExpire: types.OnExpireKill,
	})
	targetTTL := int64(1)
	if autoRenew {
		targetTTL = 2
	}
	target := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
		mode:      types.PolicyModeProxy,
		ttl:       targetTTL,
		onExpire:  types.OnExpirePause,
		autoRenew: autoRenew,
	})
	if autoRenew {
		// Let half of targetTTL elapse so AdmitData's auto_renew deadline lands
		// well after the original Deadline expires.
		time.Sleep(1 * time.Second)
	}

	releaseTx := holdWriteTx(t, cp.DB)
	renewErrCh := make(chan error, 1)
	go func() {
		if autoRenew {
			_, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, target.ID)
			renewErrCh <- err
			return
		}
		_, err := cp.App.Sandbox.Renew(ctx, cp.Tenant, "", types.Command{
			SandboxID:  target.ID,
			TTLSeconds: 60,
		})
		renewErrCh <- err
	}()

	time.Sleep(time.Until(target.Deadline) + 100*time.Millisecond)

	scanned := make(chan struct{})
	var markScanned sync.Once
	cp.Backend.Before = func(op string, res hosttypes.Resource) error {
		if op == "network" && res.VMID == blocker.VMID {
			markScanned.Do(func() { close(scanned) })
		}
		return nil
	}

	expireErrCh := make(chan error, 1)
	go func() {
		expireErrCh <- cp.App.Sandbox.ExpireLeases(ctx)
	}()

	<-scanned
	releaseTx()

	if err := <-renewErrCh; err != nil {
		t.Fatalf("concurrent renew (autoRenew=%v) failed: %v", autoRenew, err)
	}
	if err := <-expireErrCh; err != nil {
		t.Fatalf("ExpireLeases failed: %v", err)
	}
	cp.Backend.Before = nil

	got, err := cp.App.Catalog.Get(ctx, cp.Tenant, target.ID)
	if err != nil || got.State != types.StateRunning || !got.Deadline.After(target.Deadline) {
		t.Fatalf("expected renewed sandbox to remain running: %+v (orig deadline=%v), %v", got, target.Deadline, err)
	}
	assertDataplaneAdmitted(t, ctx, cp, target.ID)
	assertExplicitPauseWorks(t, ctx, cp, target.ID)
}

func TestExpireLeasesSkipsPauseWhenDeadlineChanged(t *testing.T) {
	t.Parallel()

	t.Run("pause_resume_race", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		cp := openLifecycleRealEgressCP(t, nil)

		blocker := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
			mode:     types.PolicyModeDirect,
			ttl:      1,
			onExpire: types.OnExpireKill,
		})
		target := claimSandboxWithPolicy(t, ctx, cp, policyClaimSpec{
			mode:     types.PolicyModeProxy,
			ttl:      2,
			onExpire: types.OnExpirePause,
		})
		time.Sleep(time.Until(target.Deadline) + 100*time.Millisecond)

		var raced sync.Once
		var raceErr error
		var resumedDeadline time.Time
		cp.Backend.Before = func(op string, res hosttypes.Resource) error {
			if op != "network" || res.VMID != blocker.VMID {
				return nil
			}
			raced.Do(func() {
				if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", target.ID); err != nil {
					raceErr = err
					return
				}
				resumed, err := cp.App.Sandbox.Resume(ctx, cp.Tenant, "", target.ID)
				if err != nil {
					raceErr = err
					return
				}
				resumedDeadline = resumed.Deadline
			})
			return nil
		}

		if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
			t.Fatalf("ExpireLeases failed: %v", err)
		}
		cp.Backend.Before = nil
		if raceErr != nil {
			t.Fatalf("Pause->Resume during expire scan failed: %v", raceErr)
		}

		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, target.ID)
		if err != nil || got.State != types.StateRunning || !got.Deadline.Equal(resumedDeadline) {
			t.Fatalf("expected resumed sandbox to remain running: %+v (resumed deadline=%v), %v", got, resumedDeadline, err)
		}
		assertDataplaneAdmitted(t, ctx, cp, target.ID)
		assertExplicitPauseWorks(t, ctx, cp, target.ID)
	})

	t.Run("concurrent_renew_race", func(t *testing.T) {
		t.Parallel()
		runExpirePauseConcurrentRenewRace(t, false)
	})

	t.Run("concurrent_auto_renew_race", func(t *testing.T) {
		t.Parallel()
		runExpirePauseConcurrentRenewRace(t, true)
	})
}
