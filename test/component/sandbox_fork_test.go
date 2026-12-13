package component_test

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestForkBatchCreatesIndependentBranchesAndCleansEphemeralSnapshot(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	forked, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "", source.ID, types.ForkRequest{
		Count:      3,
		TTLSeconds: 60,
		Policy:     policyForLifecycleMode(types.PolicyModeNone),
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
	assertNoSnapshotsOnDisk(t, cp.StateDir)
	if cp.Backend.Count("capture") != 1 {
		t.Fatal("running fork must capture exactly once")
	}
	cp.Reopen(t, nil)
	for _, branch := range forked.Sandboxes {
		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, branch.ID)
		if err != nil || got.ProvisionSource != "fork" {
			t.Fatalf("branch after restart = %+v, %v", got, err)
		}
	}
	if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", source.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	captures := cp.Backend.Count("capture")
	paused, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "", source.ID, types.ForkRequest{
		Count: 2,
	})
	if err != nil || len(paused.Sandboxes) != 2 || cp.Backend.Count("capture") != captures {
		t.Fatalf("paused fork must reuse the suspension: %+v, %v", paused, err)
	}
	if list, err := cp.App.Catalog.Checkpoints(ctx, cp.Tenant); err != nil || len(list) != 0 {
		t.Fatalf("fork leaked checkpoints: %+v, %v", list, err)
	}
}

func TestForkPartialFailureCleansUpLaunchedBranches(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot := checkpointSandbox(t, cp, source.ID)

	var cloneLaunches atomic.Int32
	injectedErr := errors.New("injected branch-2 launch failure")
	cp.Backend.Before = func(name string, _ hosttypes.Resource) error {
		if name == "launch" && cloneLaunches.Add(1) == 2 {
			return injectedErr
		}
		return nil
	}
	if _, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ForkRequest{
		Count:      3,
		TTLSeconds: 60,
		Policy:     policyForLifecycleMode(types.PolicyModeNone),
	}); !errors.Is(err, injectedErr) {
		t.Fatalf("partial fork failure = %v, want %v", err, injectedErr)
	}
	cp.Backend.Before = nil

	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", shot.ID); err != nil {
		t.Fatal(err)
	}
	assertNoSnapshotsOnDisk(t, cp.StateDir)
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
	ctx := t.Context()
	if _, err := cp.App.Tenants.PutTenant(ctx, cp.Root, types.Tenant{
		ID:            "tenant",
		Token:         harness.TenantToken,
		MaxSandboxes:  32,
		MaxStorageMiB: 16384,
	}); err != nil {
		t.Fatal(err)
	}

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot := checkpointSandbox(t, cp, source.ID)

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
			del, forkErr := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ForkRequest{
				Count:      5,
				TTLSeconds: 60,
				Policy:     policyForLifecycleMode(types.PolicyModeNone),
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
	ctx := t.Context()

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot := checkpointSandbox(t, cp, source.ID)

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

	_, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ForkRequest{
		Count:      8,
		TTLSeconds: 60,
		Policy:     policyForLifecycleMode(types.PolicyModeDirect),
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
	ctx := t.Context()

	// 1. Successful batch fork assigns an identical commit-time Deadline to all branches.
	src := claimNoneSandbox(t, cp, cp.Tenant, "src-direct")
	shot := checkpointSandbox(t, cp, src.ID)

	var bootIdx atomic.Int32
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "boot" && bootIdx.Add(1) == 1 {
			time.Sleep(40 * time.Millisecond)
		}
		return nil
	}
	forked, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "fork-unified-deadline", shot.ID, types.ForkRequest{
		Count:      2,
		TTLSeconds: 600,
		Policy:     policyForLifecycleMode(types.PolicyModeDirect),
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
	if _, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "fork-direct-gc-retry", shot.ID, types.ForkRequest{
		Count:      2,
		TTLSeconds: 600,
		Policy:     policyForLifecycleMode(types.PolicyModeDirect),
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
