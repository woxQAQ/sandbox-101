package gc_test

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenGCUnknownNormalizedRootBlocksCollection(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := testapp.GoldenSupplyFixture(t, 1)
	runtime.Mu.Lock()
	runtime.FailBoot = true
	runtime.Mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if acceptedRecord, err := service.CommandAdmission.Execute(ctx, auth.Principal{
		TenantID: "tenant",
	}, "refill", workflow.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	}); err == nil || acceptedRecord.Status != "failed" {
		t.Fatal(acceptedRecord, err)
	}
	// A source lease whose purpose no step kind declares is an unknown holder:
	// the snapshot is reachable from a business row the fence cannot classify.
	if _, err := service.State.Database().Exec("INSERT INTO snapshot_source_leases(snapshot_id,operation_id,step_key) SELECT (SELECT id FROM snapshots LIMIT 1),operation_id,'supply' FROM operation_steps WHERE step_key='supply' AND action='refill' LIMIT 1"); err != nil {
		t.Fatal(err)
	}
	var before, after int
	if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM operations").Scan(&before); err != nil {
		t.Fatal(err)
	}
	report, err := service.GC.Collect(ctx, auth.Principal{
		Root:     true,
		TenantID: "root",
	}, "gc", types.GCOptions{
		Budget: 10 * time.Second,
	})
	if err != nil || !report.Blocked || len(report.Collected) != 0 {
		t.Fatal("unknown root did not fence collection", report, err)
	}
	if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM operations").Scan(&after); err != nil || before != after {
		t.Fatal("blocked graph admitted destructive work", before, after, err)
	}
	var pending int
	if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind='supply'").Scan(&pending); err != nil || pending != 1 {
		t.Fatal("blocked graph lost supply responsibility", pending, err)
	}
}

func TestHavenGCChecksRestoreHostAfterReadingLease(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	var backend gcCompatibilityBackend
	service, _ := testapp.ColdServiceWithOptions(t, application.Options{
		Fault: faults.Check,
	}, func(runtime *testfixture.ColdRuntime) loomtypes.Backend {
		backend.Backend = testfixture.RestorableBackend(runtime)
		return &backend
	})
	accepted, _ := testfixture.CaptureReady(t, service, "capture")
	capture := testutil.AwaitCapture(t, service, accepted.ID)
	faults.Set(func(point string) error {
		if point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	})
	clone := testfixture.AdmitCloneFixture(t, service, capture.Input.Snapshot.ID, "leased-clone")
	faults.Set(nil)
	// The store has one connection. A host check while GC owns it would observe
	// InUse > 0. The changed host must still fence collection after that read.
	backend.connectionsInUse.Store(-1)
	backend.observe.Store(service.State.Database())
	report, err := service.GC.Collect(t.Context(), auth.Principal{
		Root:     true,
		TenantID: "root",
	}, "", types.GCOptions{
		DryRun: true,
		Budget: 15 * time.Second,
	})
	if err != nil || !report.Blocked || backend.connectionsInUse.Load() != 0 || !slices.ContainsFunc(report.Deferred, func(item types.GCItem) bool {
		return item.Kind == "source_lease" && item.ID == clone.ID
	}) {
		t.Fatalf("host compatibility for leased clone %s: connections in use=%d report=%+v err=%v", clone.ID, backend.connectionsInUse.Load(), report, err)
	}
}

type gcCompatibilityBackend struct {
	loomtypes.Backend

	observe          atomic.Pointer[store.Database]
	connectionsInUse atomic.Int64
}

func (b *gcCompatibilityBackend) Compatibility() string {
	if db := b.observe.Load(); db != nil {
		b.connectionsInUse.CompareAndSwap(-1, int64(db.Stats().InUse))
		return "changed-gc-host"
	}
	return b.Backend.Compatibility()
}
