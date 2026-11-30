package workflows_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
)

// hostRuntime is the logical budget one cold fixture VM freezes: its disk and
// its admitted memory margin and vCPUs.
func hostRuntime() quota.HostBound {
	shape := testfixture.ColdShape
	return quota.HostBound{
		Bytes:     shape.DiskMiB << 20,
		MemoryMiB: shape.MemoryMiB + 128,
		CPUs:      int64(shape.VCPUs),
	}
}

func hostUsage(t *testing.T, service *application.App) quota.HostBound {
	t.Helper()
	usage, err := quota.HostUsage(context.Background(), service.State.Database())
	if err != nil {
		t.Fatal(err)
	}
	return usage
}

func liveVMs(t *testing.T, service *application.App) int {
	t.Helper()
	var count int
	if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM vms WHERE deleted_at IS NULL").Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestHavenHostBudgetSerializesConcurrentAdmission(t *testing.T) {
	testutil.ParallelLifecycle(t)
	shape, runtime := testfixture.ColdShape, hostRuntime()
	// Capacity for exactly one logical VM: the second admission must observe the
	// first one's committed rows instead of the same free capacity.
	service, _, _ := testapp.SandboxCapacityFixture(t, application.Options{
		MaxMemoryMiB: runtime.MemoryMiB,
		MaxVCPUs:     8,
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	command := operation.Intent{
		Action:     "claim",
		Image:      testfixture.ColdImage,
		Shape:      shape,
		TTLSeconds: 60,
	}
	type outcome struct {
		accepted operation.State
		err      error
	}
	results := make([]outcome, 2)
	var start, done sync.WaitGroup
	start.Add(1)
	for index := range results {
		done.Add(1)
		go func(index int) {
			defer done.Done()
			start.Wait()
			results[index].accepted, results[index].err = service.Sandboxes.AdmitClaim(ctx, principal, fmt.Sprintf("concurrent-%d", index), command)
		}(index)
	}
	start.Done()
	done.Wait()
	var admitted, refused int
	for _, result := range results {
		switch {
		case result.err == nil:
			admitted++
			if _, err := service.OperationMonitor.Wait(ctx, principal, result.accepted.ID); err != nil {
				t.Fatal(err)
			}
		case errors.Is(result.err, errs.ErrExhausted):
			refused++
			if result.accepted.ID != "" {
				t.Fatal("refused admission returned an operation")
			}
		default:
			t.Fatal(result.err)
		}
	}
	if admitted != 1 || refused != 1 {
		t.Fatal("concurrent admissions did not serialize on the node budget", admitted, refused)
	}
	if usage := hostUsage(t, service); usage != runtime || liveVMs(t, service) != 1 {
		t.Fatal("admitted VM is not the only host budget holder", usage, liveVMs(t, service))
	}
}

func TestHavenHostBudgetCountsVMSurvivingRestart(t *testing.T) {
	testutil.ParallelLifecycle(t)
	shape, runtime := testfixture.ColdShape, hostRuntime()
	service, _, backend := testapp.SandboxCapacityFixture(t, application.Options{
		MaxMemoryMiB: runtime.MemoryMiB,
		MaxVCPUs:     8,
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{App: service}).Claim(t, "survivor", nil, testfixtureNoEgress(t))
	before := hostUsage(t, service)
	if before != runtime {
		t.Fatal("admitted VM did not own the runtime budget", before)
	}
	service = testapp.ReopenCloneService(t, service, backend)
	if after := hostUsage(t, service); after != before {
		t.Fatal("restart lost a surviving VM's budget", before, after)
	}
	if _, err := service.Sandboxes.AdmitClaim(ctx, principal, "second", operation.Intent{
		Action:     "claim",
		Image:      testfixture.ColdImage,
		Shape:      shape,
		TTLSeconds: 60,
	}); !errors.Is(err, errs.ErrExhausted) {
		t.Fatal("surviving VM no longer counted", err)
	}
	if liveVMs(t, service) != 1 || claim.Result.SandboxID == "" {
		t.Fatal("restart changed VM ownership")
	}
}

func TestHavenImportLandedBytesSurviveRestart(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _ := testapp.FailedCachedImport(t, nil)
	read := func() (bound, landed int64) {
		t.Helper()
		if err := service.State.Database().QueryRow(`SELECT
			(SELECT COALESCE(SUM(host_bytes),0) FROM images WHERE manifest IS NULL),
			(SELECT COALESCE(SUM(host_bytes),0) FROM image_caches WHERE deleted_at IS NULL)`).Scan(&bound, &landed); err != nil {
			t.Fatal(err)
		}
		return bound, landed
	}
	unlanded, landed := read()
	if unlanded <= 0 || landed <= 0 {
		t.Fatal("fixture did not retain an unlanded bound beside a landed layer", unlanded, landed)
	}
	usage := hostUsage(t, service)
	if usage.Bytes != unlanded+landed || usage.MemoryMiB != 0 || usage.CPUs != 0 {
		t.Fatal("import budget is not the sum of its own rows", usage, unlanded, landed)
	}
	service = testapp.ReopenCloneService(t, service, service.Options.Backend)
	if after := hostUsage(t, service); after != usage {
		t.Fatal("restart changed landed and unlanded import bytes", usage, after)
	}
	if again, againLanded := read(); again != unlanded || againLanded != landed {
		t.Fatal("restart rewrote the import charge split", unlanded, again, landed, againLanded)
	}
}

func TestHavenForkBatchPeakSurvivesPartialAllocation(t *testing.T) {
	testutil.ParallelLifecycle(t)
	shape, runtime := testfixture.ColdShape, hostRuntime()
	var interrupt atomic.Bool
	interrupt.Store(true)
	// Capacity for the source, the two-branch group peak and the branches that
	// replace it while it is still charged.
	service, _, backend := testapp.SandboxCapacityFixture(t, application.Options{
		MaxMemoryMiB: 5 * runtime.MemoryMiB,
		MaxVCPUs:     8,
		Fault: func(point string) error {
			if point == "fork_admitted" && interrupt.CompareAndSwap(true, false) {
				return errs.ErrInterrupted
			}
			return nil
		},
	}, testfixture.RestorableBackend)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{App: service}).Claim(t, "fork-source", nil, testfixtureNoEgress(t))
	checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", operation.Intent{
		Action:    "checkpoint",
		SandboxID: claim.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, checkpoint.ID); err != nil {
		t.Fatal(err)
	}
	batch := operation.Intent{
		Action:       "fork",
		CheckpointID: checkpoint.Result.CheckpointID,
		Count:        2,
	}
	oversized := batch
	oversized.Count = 5
	if accepted, err := service.Forks.AdmitFork(ctx, principal, "too-many", oversized); !errors.Is(err, errs.ErrExhausted) || accepted.ID != "" {
		t.Fatal("oversized batch was admitted", accepted, err)
	}
	accepted, err := service.Forks.AdmitFork(ctx, principal, "batch", batch)
	if err != nil && !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal(err)
	}
	forecast := quota.HostBound{
		Bytes:     2 * ((2*(shape.MemoryMiB+shape.DiskMiB) + 64) << 20),
		MemoryMiB: 2 * (shape.MemoryMiB + 128),
		CPUs:      2 * int64(shape.VCPUs),
	}
	if count, err := quota.CountStepHostCharge(ctx, service.State.Database(), accepted.ID, "fork_group", forecast); err != nil || count != 1 {
		t.Fatal("batch peak was not frozen on its group step", count, err)
	}
	partial := hostUsage(t, service)
	if partial.MemoryMiB != runtime.MemoryMiB+forecast.MemoryMiB || partial.CPUs != runtime.CPUs+forecast.CPUs {
		t.Fatal("unallocated batch peak is not charged", partial, forecast)
	}
	if liveVMs(t, service) != 1 {
		t.Fatal("batch allocated branches before its peak was accepted", liveVMs(t, service))
	}
	service = testapp.ReopenCloneService(t, service, backend)
	if after := hostUsage(t, service); after != partial {
		t.Fatal("restart dropped an unallocated batch peak", partial, after)
	}
	if err = service.Reconcile.ResumePending(); err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, accepted.ID); err != nil {
		t.Fatal(err)
	}
	if count, err := quota.CountStepHostCharge(ctx, service.State.Database(), accepted.ID, "fork_group", forecast); err != nil || count != 0 {
		t.Fatal("allocated batch kept its group peak", count, err)
	}
	allocated := hostUsage(t, service)
	if allocated != partial || liveVMs(t, service) != 3 {
		t.Fatal("branch handoff changed the charged peak", partial, allocated, liveVMs(t, service))
	}
}

// testfixtureNoEgress keeps the claim command's policy separate from the
// capacity assertions above.
func testfixtureNoEgress(t *testing.T) egress.Policy {
	t.Helper()
	return egress.Policy{Mode: "none"}
}
