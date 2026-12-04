package workflows_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// hostRuntime is the logical budget one cold fixture VM freezes: its disk and
// its admitted memory margin and vCPUs.
func hostRuntime() store.HostBound {
	shape := testfixture.ColdShape
	return store.HostBound{
		Bytes:     shape.DiskMiB << 20,
		MemoryMiB: shape.MemoryMiB + 128,
		CPUs:      int64(shape.VCPUs),
	}
}

func hostUsage(t *testing.T, service *application.App) store.HostBound {
	t.Helper()
	usage, err := store.HostUsage(context.Background(), service.State.Database())
	if err != nil {
		t.Fatal(err)
	}
	return usage
}

func liveVMs(t *testing.T, service *application.App) int {
	t.Helper()
	var count int
	if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM vms").Scan(&count); err != nil {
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
	principal := auth.Principal{
		TenantID: "tenant",
	}
	command := workflow.Intent{
		Action:     "claim",
		Image:      testfixture.ColdImage,
		Shape:      shape,
		TTLSeconds: 60,
	}
	type outcome struct {
		accepted workflow.State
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
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "survivor", nil, testfixtureNoEgress(t))
	before := hostUsage(t, service)
	if before != runtime {
		t.Fatal("admitted VM did not own the runtime budget", before)
	}
	service = testapp.ReopenCloneService(t, service, backend)
	if after := hostUsage(t, service); after != before {
		t.Fatal("restart lost a surviving VM's budget", before, after)
	}
	if _, err := service.Sandboxes.AdmitClaim(ctx, principal, "second", workflow.Intent{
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
			(SELECT COALESCE(SUM(host_bytes),0) FROM image_caches)`).Scan(&bound, &landed); err != nil {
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

func TestRunningForkChargesCaptureOnceAtAdmission(t *testing.T) {
	testutil.ParallelLifecycle(t)
	const branches = 2
	faults := &testfixture.SnapshotFaults{}
	app, _, backend := testapp.SandboxCapacityFixture(t, application.Options{
		Fault: faults.Check,
	}, testfixture.RestorableBackend)
	ctx := t.Context()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: app,
	}).Claim(t, "source", nil, testfixtureNoEgress(t))
	before := hostUsage(t, app)
	faults.Set(func(point string) error {
		if point == "capture_admitted" {
			return errs.ErrInterrupted
		}
		return nil
	})
	batch, err := app.Forks.AdmitFork(ctx, principal, "batch", workflow.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     branches,
	})
	if !errors.Is(err, errs.ErrInterrupted) || batch.ID == "" || batch.Result.SnapshotID == "" {
		t.Fatalf("expected a committed fork and capture before dispatch: %+v, %v", batch, err)
	}
	forecast := forkHostForecast(branches)
	if n, err := store.CountStepHostCharge(ctx, app.State.Database(), batch.ID, "fork_group", forecast); err != nil || n != 1 {
		t.Fatalf("fork group does not own the branch forecast: n=%d err=%v", n, err)
	}
	shape := testfixture.ColdShape
	captureBytes := (2*shape.MemoryMiB + shape.DiskMiB + 224) << 20
	want := store.HostBound{
		Bytes:     before.Bytes + forecast.Bytes + captureBytes,
		MemoryMiB: before.MemoryMiB + forecast.MemoryMiB,
		CPUs:      before.CPUs + forecast.CPUs,
	}
	if got := hostUsage(t, app); got != want {
		t.Fatalf("host budget at capture admission = %+v, want %+v", got, want)
	}
	if rebound, err := app.Sandboxes.AdmitConfigure(ctx, principal, "during-capture", workflow.Intent{
		Action:    "configure",
		SandboxID: source.Result.SandboxID,
	}); !errors.Is(err, errs.ErrConflict) || rebound.ID != "" {
		t.Fatalf("configuration displaced the active capture: %+v, %v", rebound, err)
	}
	app = testapp.ReopenCloneService(t, app, backend)
	if result, err := app.OperationMonitor.Wait(ctx, principal, batch.ID); err != nil || result.Status != "succeeded" {
		t.Fatalf("recovering fork after capture admission: status=%q err=%v", result.Status, err)
	}
}

func TestHavenForkBatchPeakSurvivesPartialAllocation(t *testing.T) {
	testutil.ParallelLifecycle(t)
	shape, runtime := testfixture.ColdShape, hostRuntime()
	const branches = 2
	faults := &testfixture.SnapshotFaults{}
	service, _, backend := testapp.SandboxCapacityFixture(t, application.Options{
		MaxMemoryMiB: (1 + branches) * runtime.MemoryMiB,
		MaxVCPUs:     (1 + branches) * shape.VCPUs,
		Fault:        faults.Check,
	}, testfixture.RestorableBackend)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "fork-source", nil, testfixtureNoEgress(t))
	checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", workflow.Intent{
		Action:    "checkpoint",
		SandboxID: claim.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, checkpoint.ID); err != nil {
		t.Fatal(err)
	}
	// One source disk, one shared checkpoint (disk + RAM), and one disk per branch.
	wantTenant := tenant.Usage{
		Slots:      1 + branches,
		StorageMiB: (2+branches)*shape.DiskMiB + shape.MemoryMiB,
	}
	if _, err = service.Tenants.PutTenant(ctx, auth.Principal{
		Root: true,
	}, types.Tenant{
		ID:            principal.TenantID,
		Token:         "fork-test-token",
		MaxSandboxes:  wantTenant.Slots,
		MaxStorageMiB: wantTenant.StorageMiB,
	}); err != nil {
		t.Fatal(err)
	}
	before := hostUsage(t, service)
	batch := workflow.Intent{
		Action:       "fork",
		CheckpointID: checkpoint.Result.CheckpointID,
		Count:        branches,
	}
	oversized := batch
	oversized.Count++
	if accepted, err := service.Forks.AdmitFork(ctx, principal, "too-many", oversized); !errors.Is(err, errs.ErrExhausted) || accepted.ID != "" {
		t.Fatal("oversized batch was admitted", accepted, err)
	}
	var funded atomic.Int32
	setFundingError := func(fundingErr error) {
		funded.Store(0)
		faults.Set(func(point string) error {
			if point == "provision_resources_funded" && funded.Add(1) == branches {
				return fundingErr
			}
			return nil
		})
	}
	writeErr := errors.New("branch funding write interrupted")
	setFundingError(writeErr)
	accepted, err := service.Forks.AdmitFork(ctx, principal, "batch", batch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, accepted.ID); !errors.Is(err, writeErr) || funded.Load() != branches {
		t.Fatalf("allocation did not reach the last funded branch: branches=%d err=%v", funded.Load(), err)
	}
	forecast := forkHostForecast(branches)
	wantHost := store.HostBound{
		Bytes:     before.Bytes + forecast.Bytes,
		MemoryMiB: before.MemoryMiB + forecast.MemoryMiB,
		CPUs:      before.CPUs + forecast.CPUs,
	}
	parentStorage := tenant.Cost{
		CostIdentity: tenant.CostIdentity{
			TenantID:        principal.TenantID,
			Kind:            "pending_storage",
			Key:             accepted.ID + ":fork_group",
			SourceOperation: accepted.ID,
		},
		StorageMiB: branches * shape.DiskMiB,
	}
	assertBudget := func(parentCharges int64) {
		t.Helper()
		db := service.State.Database()
		if got, err := tenant.TenantUsage(ctx, db, principal.TenantID); err != nil || got != wantTenant {
			t.Fatal("batch tenant usage", got, wantTenant, err)
		}
		if got := hostUsage(t, service); got != wantHost {
			t.Fatal("batch host usage", got, wantHost)
		}
		if got, err := tenant.CountMatchingCost(ctx, db, parentStorage); err != nil || got != parentCharges {
			t.Fatal("parent storage forecast", got, parentCharges, err)
		}
		if got, err := store.CountStepHostCharge(ctx, db, accepted.ID, "fork_group", forecast); err != nil || got != parentCharges {
			t.Fatal("parent host forecast", got, parentCharges, err)
		}
	}
	assertBudget(1)
	group, err := sandbox.LoadFork(ctx, service.State.Database(), accepted.ID)
	if err != nil || group.State.Phase != "captured" || group.State.Error != "" || group.State.Batch != nil {
		t.Fatal("rolled-back allocation changed parent intent", group.State, err)
	}
	assertNoForkBranches(t, service, accepted.ID)
	for _, other := range []error{
		errs.ErrUnknown,
		errs.ErrManualRecovery,
		writeErr,
	} {
		setFundingError(fmt.Errorf("branch admission: %w", errors.Join(errs.ErrExhausted, other)))
		if handled, err := service.Forks.Resume(accepted.ID); !handled || !errors.Is(err, other) || !errors.Is(err, errs.ErrExhausted) {
			t.Fatalf("resume with mixed refusal: handled=%v, err=%v, want both exhausted and %v", handled, err, other)
		}
		group, err := sandbox.LoadFork(ctx, service.State.Database(), accepted.ID)
		if err != nil || group.State.Phase != "captured" || group.State.Error != "" {
			t.Fatal("mixed refusal advanced the parent", group.State, err)
		}
		assertBudget(1)
		assertNoForkBranches(t, service, accepted.ID)
	}
	service = testapp.ReopenCloneService(t, service, backend)
	result, err := service.OperationMonitor.Wait(ctx, principal, accepted.ID)
	if err != nil || result.Status != "succeeded" || liveVMs(t, service) != 1+branches {
		t.Fatal("fork did not deliver its batch at exact capacity", result, err)
	}
	assertBudget(0)
}

func TestHavenForkRetiresForecastAfterAllocationFailure(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, _, backend := testapp.SandboxCapacityFixture(t, application.Options{
		Fault: faults.Check,
	}, testfixture.RestorableBackend)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, testfixtureNoEgress(t))
	checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", workflow.Intent{
		Action:    "checkpoint",
		SandboxID: source.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	hostBefore := hostUsage(t, service)
	tenantBefore, err := tenant.TenantUsage(ctx, service.State.Database(), principal.TenantID)
	if err != nil {
		t.Fatal(err)
	}
	const branches = 2
	var funded atomic.Int32
	faults.Set(func(point string) error {
		switch point {
		case "provision_resources_funded":
			if funded.Add(1) == branches {
				return fmt.Errorf("branch admission: %w", errors.Join(errs.ErrExhausted, fmt.Errorf("network: %w", networkCapacityError{})))
			}
		case "fork_completion_before_commit":
			return errs.ErrInterrupted
		}
		return nil
	})
	batch := workflow.Intent{
		Action:       "fork",
		CheckpointID: checkpoint.Result.CheckpointID,
		Count:        branches,
	}
	accepted, err := service.Forks.AdmitFork(ctx, principal, "failed-batch", batch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, accepted.ID); !errors.Is(err, errs.ErrInterrupted) || funded.Load() != branches {
		t.Fatalf("expected interrupted compensation after %d funded branches, got %d: %v", branches, funded.Load(), err)
	}
	group, err := sandbox.LoadFork(ctx, service.State.Database(), accepted.ID)
	if err != nil || group.State.Phase != "compensating" || group.State.Batch != nil {
		t.Fatal("expected unallocated fork in compensation", group.State, err)
	}
	parentStorage := tenant.Cost{
		CostIdentity: tenant.CostIdentity{
			TenantID:        principal.TenantID,
			Kind:            "pending_storage",
			Key:             accepted.ID + ":fork_group",
			SourceOperation: accepted.ID,
		},
		StorageMiB: branches * testfixture.ColdShape.DiskMiB,
	}
	if count, err := tenant.CountMatchingCost(ctx, service.State.Database(), parentStorage); err != nil || count != 1 {
		t.Fatal("lost original storage forecast before compensation committed", count, err)
	}
	if count, err := store.CountStepHostCharge(ctx, service.State.Database(), accepted.ID, "fork_group", forkHostForecast(branches)); err != nil || count != 1 {
		t.Fatal("lost original host forecast before compensation committed", count, err)
	}
	assertNoForkBranches(t, service, accepted.ID)

	service = testapp.ReopenCloneService(t, service, backend)
	failed, err := service.OperationMonitor.Wait(ctx, principal, accepted.ID)
	if err == nil || failed.Status != "failed" || failed.Result.Error != "fork batch allocation could not be admitted" {
		t.Fatal("restart did not finish the original allocation failure", failed, err)
	}
	service = testapp.ReopenCloneService(t, service, backend)
	replay, err := service.Forks.AdmitFork(ctx, principal, "failed-batch", batch)
	if err != nil || !reflect.DeepEqual(replay, failed) {
		t.Fatal("retry changed the failed fork result", replay, err)
	}
	assertNoForkBranches(t, service, accepted.ID)
	db := service.State.Database()
	if count, err := tenant.CountMatchingCost(ctx, db, parentStorage); err != nil || count != 0 {
		t.Fatal("original storage forecast survived compensation", count, err)
	}
	if count, err := store.CountStepHostCharge(ctx, db, accepted.ID, "fork_group", store.HostBound{}); err != nil || count != 1 {
		t.Fatal("original fork host charge was not cleared", count, err)
	}
	if got := hostUsage(t, service); got != hostBefore {
		t.Fatal("compensation changed source host usage", got, hostBefore)
	}
	if got, err := tenant.TenantUsage(ctx, db, principal.TenantID); err != nil || got != tenantBefore {
		t.Fatal("compensation changed source tenant usage", got, tenantBefore, err)
	}
	for _, target := range group.Input.Targets {
		current, err := sandbox.LoadSandbox(ctx, db, target.ID, target.TenantID)
		if err != nil || current.Birth != target.Birth || current.State != "terminated" || current.VMID != "" {
			t.Fatal("unallocated target did not retire", current, err)
		}
	}
}

// The network allocator can report exhaustion through Is without returning the sentinel.
type networkCapacityError struct{}

func (networkCapacityError) Error() string {
	return "network capacity reached"
}

func (networkCapacityError) Is(target error) bool {
	return target == errs.ErrExhausted
}

func forkHostForecast(branches int64) store.HostBound {
	shape, runtime := testfixture.ColdShape, hostRuntime()
	return store.HostBound{
		Bytes:     branches * ((2*(shape.MemoryMiB+shape.DiskMiB) + 64) << 20),
		MemoryMiB: branches * runtime.MemoryMiB,
		CPUs:      branches * runtime.CPUs,
	}
}

func assertNoForkBranches(t *testing.T, service *application.App, parentID string) {
	t.Helper()
	var branchOps, links int
	err := service.State.Database().QueryRow(`SELECT
		(SELECT COUNT(*) FROM operations WHERE idem_key GLOB ?),
		(SELECT COUNT(*) FROM operation_steps WHERE operation_id=? AND step_key LIKE 'link:branch:%')`,
		parentID+":branch:*", parentID).Scan(&branchOps, &links)
	if err != nil || branchOps != 0 || links != 0 || liveVMs(t, service) != 1 {
		t.Fatal("rolled-back branch allocation left operations, links or VMs", branchOps, links, liveVMs(t, service), err)
	}
}

// testfixtureNoEgress keeps the claim command's policy separate from the
// capacity assertions above.
func testfixtureNoEgress(t *testing.T) egress.Policy {
	t.Helper()
	return egress.Policy{
		Mode: "none",
	}
}
