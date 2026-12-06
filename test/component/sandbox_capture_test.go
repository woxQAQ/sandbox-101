package component_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/woxQAQ/haven/internal/application"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/test/harness"
	"github.com/woxQAQ/haven/types"
)

func TestColdLaunchFaultReclaimsHostBudget(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	injectedErr := errors.New("injected launch fault")

	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.Fault = func(point string) error {
			if point == "vm.launch" {
				return injectedErr
			}
			return nil
		}
	})

	if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "fault-launch", types.Command{
		Action:     types.ActionClaim,
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 120,
		Policy:     types.Policy{Mode: types.PolicyModeNone},
	}); !errors.Is(err, injectedErr) {
		t.Fatalf("vm.launch fault = %v, want injected error", err)
	}
	if usage, err := store.HostUsage(ctx, cp.DB); err != nil || usage.MemoryMiB != 0 || usage.CPUs != 0 {
		t.Fatalf("leaked host budget after vm.launch fault: %+v, %v", usage, err)
	}
}

func TestCaptureFaultsUnpauseSourceAndReclaimBudget(t *testing.T) {
	t.Parallel()
	for _, point := range []string{"capture.pause", "capture.vm"} {
		t.Run(point, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			var faultPoint atomic.Value
			faultPoint.Store("")
			injectedErr := errors.New("injected capture fault")

			cp := harness.OpenControlPlane(t, func(opts *application.Options) {
				opts.Fault = func(p string) error {
					if faultPoint.Load().(string) == p {
						return injectedErr
					}
					return nil
				}
			})

			source := claimNoneSandbox(t, cp, cp.Tenant, "fault-source")
			baselineUsage, err := store.HostUsage(ctx, cp.DB)
			if err != nil {
				t.Fatal(err)
			}

			faultPoint.Store(point)
			if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-"+point, source.ID); !errors.Is(err, injectedErr) {
				t.Fatalf("%s fault = %v, want injected error", point, err)
			}
			faultPoint.Store("")

			obs, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[source.VMID])
			if err != nil || !obs.Alive || obs.Paused {
				t.Fatalf("after %s fault, source VM not alive/unpaused: %+v, %v", point, obs, err)
			}
			afterUsage, err := store.HostUsage(ctx, cp.DB)
			if err != nil || afterUsage.MemoryMiB != baselineUsage.MemoryMiB || afterUsage.CPUs != baselineUsage.CPUs {
				t.Fatalf("host budget leaked after %s: got %+v want %+v", point, afterUsage, baselineUsage)
			}
		})
	}
}

func TestForkSnapshotPinProtectsEphemeralSnapshotFromConcurrentGC(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := harness.OpenControlPlane(t, nil)

	source := claimNoneSandbox(t, cp, cp.Tenant, "gc-race-source")

	// Trigger a full mutating GC sweep right when Fork prepares its cloned branch VM,
	// while the ephemeral unpublished fork snapshot exists with published=0 and zero
	// paused-sandbox references. SnapshotPins must prevent GC from deleting it.
	var gcRan atomic.Bool
	cp.Backend.Before = func(op string, _ loomtypes.Resource) error {
		if op == "prepare" && !gcRan.Swap(true) {
			if _, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{Batch: 64}); err != nil {
				return err
			}
		}
		return nil
	}

	forked, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "gc-race-fork", types.Command{
		Action:    types.ActionFork,
		SandboxID: source.ID,
		Count:     2,
	})
	if err != nil {
		t.Fatalf("fork failed under concurrent GC sweep: %v", err)
	}
	if !gcRan.Load() {
		t.Fatal("expected concurrent GC sweep to run during fork")
	}
	if len(forked.Sandboxes) != 2 {
		t.Fatalf("fork count = %d, want 2", len(forked.Sandboxes))
	}

	report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{DryRun: true, Batch: 64})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range report.Candidates {
		if item.Kind == "snapshot" {
			t.Fatalf("orphan ephemeral fork snapshot remained after fork completion: %+v", item)
		}
	}
}
