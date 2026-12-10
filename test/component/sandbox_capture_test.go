package component_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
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
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}); !errors.Is(err, injectedErr) {
		t.Fatalf("vm.launch fault = %v, want injected error", err)
	}
	if usage, err := sandbox.HostUsage(ctx, cp.DB); err != nil || usage.MemoryMiB != 0 || usage.CPUs != 0 {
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
			baselineUsage, err := sandbox.HostUsage(ctx, cp.DB)
			if err != nil {
				t.Fatal(err)
			}

			faultPoint.Store(point)
			if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-"+point, types.Command{
				SandboxID: source.ID,
			}); !errors.Is(err, injectedErr) {
				t.Fatalf("%s fault = %v, want injected error", point, err)
			}
			faultPoint.Store("")

			obs, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[source.VMID])
			if err != nil || !obs.Alive || obs.Paused {
				t.Fatalf("after %s fault, source VM not alive/unpaused: %+v, %v", point, obs, err)
			}
			afterUsage, err := sandbox.HostUsage(ctx, cp.DB)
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
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "prepare" && !gcRan.Swap(true) {
			if _, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
				Batch: 64,
			}); err != nil {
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

	report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: true,
		Batch:  64,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range report.Candidates {
		if item.Kind == "snapshot" {
			t.Fatalf("orphan ephemeral fork snapshot remained after fork completion: %+v", item)
		}
	}
}

func TestCloneHotPathChecksInodeStatsAndDoctorVerifiesSnapshotSHA256(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := harness.OpenControlPlane(t, nil)

	source := claimNoneSandbox(t, cp, cp.Tenant, "snap-verify-source")
	checkpoint, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "snap-verify-cp", types.Command{
		SandboxID: source.ID,
	})
	if err != nil {
		t.Fatalf("checkpoint failed: %v", err)
	}
	snapDir := filepath.Join(cp.StateDir, "snapshots", checkpoint.ID)
	diskPath := filepath.Join(snapDir, "disk.raw")
	origInfo, err := os.Stat(diskPath)
	if err != nil {
		t.Fatal(err)
	}
	origModTime := origInfo.ModTime()

	// Forking from the sealed checkpoint succeeds via fast inode identity verification.
	forked, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "snap-verify-fork-1", types.Command{
		Action:       types.ActionFork,
		CheckpointID: checkpoint.ID,
		Count:        1,
	})
	if err != nil || len(forked.Sandboxes) != 1 {
		t.Fatalf("fork from sealed checkpoint failed: %+v, %v", forked, err)
	}

	// Mutating mtime on the sealed snapshot must cause the clone hot path to fail closed.
	shifted := origModTime.Add(5 * time.Second)
	if err := os.Chtimes(diskPath, shifted, shifted); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "snap-verify-fork-bad-mtime", types.Command{
		Action:       types.ActionFork,
		CheckpointID: checkpoint.ID,
		Count:        1,
	}); !errors.Is(err, sandbox.ErrIncompatible) {
		t.Fatalf("fork with altered mtime = %v, want ErrIncompatible", err)
	}
	if err := os.Chtimes(diskPath, origModTime, origModTime); err != nil {
		t.Fatal(err)
	}

	// Offline doctor inspection verifies full SHA-256 of ready snapshots.
	if err := cp.App.Close(ctx); err != nil {
		t.Fatal(err)
	}
	count, err := application.InspectStateReport(ctx, cp.StateDir, cp.StateDir)
	if err != nil || count != 1 {
		t.Fatalf("InspectStateReport on intact snapshot = (%d, %v), want (1, nil)", count, err)
	}

	// Simulate silent in-place bit-rot preserving inode, size, mode, and mtime:
	// offline doctor full SHA-256 verification must catch it.
	if err := os.Chmod(diskPath, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(diskPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	if _, err := f.ReadAt(one[:], 0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	one[0] ^= 0xff
	if _, err := f.WriteAt(one[:], 0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(diskPath, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(diskPath, origModTime, origModTime); err != nil {
		t.Fatal(err)
	}
	if _, err := application.InspectStateReport(ctx, cp.StateDir, cp.StateDir); err == nil {
		t.Fatal("InspectStateReport accepted bit-rotted snapshot payload")
	}
}
