package gc_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/supply"
	"github.com/woxQAQ/haven/types"
)

func TestHavenGCDryRunAndSupplyCollection(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := testapp.GoldenSupplyFixture(t, 1)
	runtime.Mu.Lock()
	runtime.FailBoot = true
	runtime.Mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	failed, err := service.CommandAdmission.Execute(ctx, authorization.Principal{
		TenantID: "tenant",
	}, "refill", workflow.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	})
	if err == nil || failed.Status != "failed" {
		t.Fatal(failed, err)
	}
	unknown := filepath.Join(service.State.Directory(), "vms", "unknown-private-entry")
	if err = os.Mkdir(unknown, 0o700); err != nil {
		t.Fatal(err)
	}
	var before, after int64
	if err = service.State.Database().QueryRow("SELECT total_changes()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	report, err := service.GC.Collect(ctx, authorization.Principal{
		Root:     true,
		TenantID: "root",
	}, "", types.GCOptions{
		DryRun: true,
		Budget: 20 * time.Second,
	})
	if err != nil || report.Blocked || len(report.Candidates) != 1 || report.Candidates[0].Kind != "supply" {
		t.Fatal(report, err)
	}
	if err = service.State.Database().QueryRow("SELECT total_changes()").Scan(&after); err != nil || before != after {
		t.Fatal("dry-run changed metadata", before, after, err)
	}
	result, err := service.GC.Collect(ctx, authorization.Principal{
		Root:     true,
		TenantID: "root",
	}, "gc", types.GCOptions{
		Batch:  1,
		Budget: 20 * time.Second,
	})
	if err != nil || len(result.Collected) != 1 {
		t.Fatal(result, err)
	}
	if _, err = os.Stat(unknown); err != nil {
		t.Fatal("collector removed unknown entry", err)
	}
	if members, err := (supply.ResourceUsage{}).WarmMembers(ctx, service.State.Database()); err != nil || members != 0 {
		t.Fatal(members, err)
	}
}

func TestHavenGCBatchAndCancellation(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := testapp.GoldenSupplyFixture(t, 2)
	runtime.Mu.Lock()
	runtime.FailBoot = true
	runtime.Mu.Unlock()
	tenant := authorization.Principal{
		TenantID: "tenant",
	}
	root := authorization.Principal{
		Root:     true,
		TenantID: "root",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	for _, key := range []string{
		"one",
		"two",
	} {
		failed, err := service.CommandAdmission.Execute(ctx, tenant, key, workflow.Intent{
			Action:     "refill",
			SnapshotID: testapp.WarmSnapshot(t, service),
		})
		if err == nil || failed.Status != "failed" {
			t.Fatal(failed, err)
		}
		// Age the failure so the shared pool key's retry backoff does not
		// block the second independent failed supply.
		if _, err := service.State.Database().Exec("UPDATE operation_steps SET completed_at='2000-01-01T00:00:00Z' WHERE operation_id=? AND step_key='supply'", failed.ID); err != nil {
			t.Fatal(err)
		}
	}
	report, err := service.GC.Collect(ctx, root, "bounded", types.GCOptions{
		Batch:  1,
		Budget: 20 * time.Second,
	})
	if err != nil || len(report.Collected) != 1 {
		t.Fatal(report, err)
	}
	var remaining int
	if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind='supply' AND cleanup_status='pending'").Scan(&remaining); err != nil || remaining != 1 {
		t.Fatal("batch consumed extra supply responsibility", remaining, err)
	}
	var before, after int
	if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM operations").Scan(&before); err != nil {
		t.Fatal(err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err = service.GC.Collect(canceled, root, "canceled", types.GCOptions{
		Batch: 1,
	}); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled collector continued admission", err)
	}
	if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM operations").Scan(&after); err != nil || before != after {
		t.Fatal("canceled collector wrote an intent", before, after, err)
	}
	report, err = service.GC.Collect(ctx, root, "rest", types.GCOptions{
		Budget: 20 * time.Second,
	})
	if err != nil || len(report.Collected) != 1 {
		t.Fatal(report, err)
	}
	if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind='supply' AND cleanup_status='pending'").Scan(&remaining); err != nil || remaining != 0 {
		t.Fatal(remaining, err)
	}
}
