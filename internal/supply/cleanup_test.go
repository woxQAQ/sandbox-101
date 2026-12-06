package supply_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestHavenRemovedTargetCleansFailedRefill(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, boundary := range []string{
		"maintenance",
		"restart after failure",
		"mismatched cleanup witness",
	} {
		t.Run(boundary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			service, _, guest := testapp.GoldenSupplyFixtureWithFault(t, 1, func(point string) error {
				if point == "warm_publication_before_commit" {
					return errs.ErrInterrupted
				}
				return nil
			})
			principal := auth.Principal{
				TenantID: "tenant",
			}
			refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", workflow.Intent{
				Action:     "refill",
				SnapshotID: testapp.WarmSnapshot(t, service),
			})
			if !errors.Is(err, errs.ErrInterrupted) {
				t.Fatal("expected interrupted refill publication", refill, err)
			}
			clone, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), refill.ID)
			if err != nil || status != "pending" || clone.Instance == "" {
				t.Fatal("expected a committed clone witness before publication", clone, status, err)
			}
			guest.Before = func(name string, resource loomtypes.Resource) error {
				if name == "info" && resource.VMID == clone.VMID && resource.Instance == clone.Instance {
					return errors.New("workload portal unavailable")
				}
				return nil
			}
			service = testapp.ReopenWithWarmTargets(t, service, nil)
			failed, err := service.OperationMonitor.Wait(ctx, principal, refill.ID)
			if err == nil || failed.Status != "failed" {
				t.Fatal("expected Guest.Info failure on the resumed clone", failed, err)
			}
			if usage, err := tenant.CurrentUsage(ctx, service.State.Database(), principal.TenantID); err != nil || usage.StorageMiB != 256 {
				t.Fatal("failed refill lost its disk charge before cleanup", usage, err)
			}
			if boundary == "mismatched cleanup witness" {
				db := service.State.Database()
				if err = testutil.RequireWrite(db.ExecContext(ctx, `UPDATE operation_steps SET cleanup_witness_hash='wrong'
					WHERE operation_id=? AND step_key='supply' AND cleanup_status='pending'`, refill.ID)); err != nil {
					t.Fatal(err)
				}
				if err = service.Reconcile.RunOnce(ctx); err != nil {
					t.Fatal(err)
				}
				var collectors int
				if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM operation_steps WHERE step_key='supply_cleanup' AND candidate_resource_id=?", clone.VMID).Scan(&collectors); err != nil || collectors != 0 {
					t.Fatal("maintenance admitted cleanup without the original witness", collectors, err)
				}
				if count, err := machine.CurrentVMCount(ctx, db, clone.VMID); err != nil || count != 1 {
					t.Fatal("lost the clone after refusing cleanup", count, err)
				}
				return
			}
			// Recovery runs without a GC round, including after a second restart.
			if boundary == "restart after failure" {
				service = testapp.ReopenWithWarmTargets(t, service, nil)
			}
			if err = service.Reconcile.RunOnce(ctx); err != nil {
				t.Fatal(err)
			}
			var collectorID string
			if err = service.State.Database().QueryRowContext(ctx, "SELECT id FROM operations WHERE scope_kind='node' AND idem_key=?", "warm-restart:"+refill.ID).Scan(&collectorID); err != nil {
				t.Fatal("recovery did not admit cleanup for the failed refill", err)
			}
			if _, err = service.OperationMonitor.WaitManagement(ctx, auth.Principal{
				Root: true,
			}, collectorID); err != nil {
				t.Fatal(err)
			}
			collector, err := supply.LoadCleanup(ctx, service.State.Database(), collectorID)
			if err != nil || collector.Phase != "complete" || collector.Input.Original.OperationID != refill.ID {
				t.Fatal("collector did not finish the failed refill", collector, err)
			}
			if collector.Input.Pool == nil || *collector.Input.Pool != clone || collector.Input.Source.State.Witness != clone.Instance {
				t.Fatal("collector lost the original clone proof", collector.Input.Pool)
			}
			if _, _, err = supply.LoadPoolReservation(ctx, service.State.Database(), refill.ID); !errors.Is(err, sql.ErrNoRows) {
				t.Fatal("completed cleanup still holds the failed refill reservation", err)
			}
			if count, err := machine.CurrentVMCount(ctx, service.State.Database(), clone.VMID); err != nil || count != 0 {
				t.Fatal("clone still occupies a VM", count, err)
			}
			if usage, err := tenant.CurrentUsage(ctx, service.State.Database(), principal.TenantID); err != nil || usage.Slots != 0 || usage.StorageMiB != 192 {
				t.Fatal("expected only the published snapshot charge after cleanup", usage, err)
			}
			if unchanged, err := service.OperationMonitor.GetForTenant(ctx, principal.TenantID, refill.ID); err != nil || !reflect.DeepEqual(unchanged, failed) {
				t.Fatal("cleanup changed the failed refill result", unchanged, err)
			}
		})
	}
}

func TestHavenSupplyCleanupRetainsPoolAfterChildRetirement(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, rejection := range []string{
		"ABORT,'private collector completion failure'",
		"IGNORE",
	} {
		t.Run(rejection, func(t *testing.T) {
			service, _, _ := testapp.GoldenSupplyFixture(t, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			original, err := service.CommandAdmission.Execute(ctx, auth.Principal{
				TenantID: "tenant",
			}, "refill", workflow.Intent{
				Action:     "refill",
				SnapshotID: testapp.WarmSnapshot(t, service),
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = service.State.Database().Exec("CREATE TRIGGER reject_collector_completion BEFORE UPDATE ON operation_steps WHEN OLD.step_key='supply_cleanup' AND NEW.status='succeeded' BEGIN SELECT RAISE(" + rejection + "); END"); err != nil {
				t.Fatal(err)
			}
			principal := auth.Principal{
				Root:     true,
				TenantID: "root",
			}
			request := supply.CleanupRequest{
				OperationID: original.ID,
			}
			accepted, err := service.SupplyCleanup.Admit(ctx, principal, "collector", request)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = service.OperationMonitor.WaitManagement(ctx, principal, accepted.ID); err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("collector did not expose rejected completion", err)
			}
			step, err := supply.LoadCleanup(ctx, service.State.Database(), accepted.ID)
			if err != nil || step.Status != "pending" || step.Phase != "admitted" || step.Input.Pool == nil {
				t.Fatal("failed collector completion changed durable intent", step, err)
			}
			if count, err := machine.CurrentVMCount(ctx, service.State.Database(), step.Input.Source.Candidate); err != nil || count != 0 {
				t.Fatal("fixture did not cross child VM retirement", count, err)
			}
			childOp, status, err := machine.LoadChildOperation(ctx, service.State.Database(), accepted.ID, "resource")
			if err != nil || status != "succeeded" || childOp.Kind != "release" {
				t.Fatal("completed child receipt was not retained", childOp, status, err)
			}
			reservation, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), original.ID)
			if err != nil || status != "cleanup" || !reflect.DeepEqual(reservation, *step.Input.Pool) {
				t.Fatal("failed collector completion lost pool custody", reservation, status, err)
			}
			var imageDigest string
			if err := service.State.Database().QueryRowContext(ctx, "SELECT image_digest FROM operation_steps WHERE operation_id=? AND step_key='supply_cleanup'", accepted.ID).Scan(&imageDigest); err != nil || imageDigest != step.Input.Source.Input.Resource.Config.Image {
				t.Fatal("failed collector completion lost image custody", imageDigest, err)
			}
			var pendingCleanup int64
			if err := service.State.Database().QueryRowContext(ctx, "SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind=? AND cleanup_resource_id=? AND cleanup_status='pending'", "supply_cleanup", step.Input.Source.Candidate).Scan(&pendingCleanup); err != nil || pendingCleanup != 1 {
				t.Fatal("failed collector completion lost allocation fence", pendingCleanup, err)
			}
			if _, err = service.State.Database().Exec("DROP TRIGGER reject_collector_completion"); err != nil {
				t.Fatal(err)
			}
			replay, err := service.SupplyCleanup.Admit(ctx, principal, "collector", request)
			if err != nil || replay.ID != accepted.ID {
				t.Fatal("collector replay changed original operation", replay, err)
			}
			if _, err = service.OperationMonitor.WaitManagement(ctx, principal, accepted.ID); err != nil {
				t.Fatal(err)
			}
			done, err := supply.LoadCleanup(ctx, service.State.Database(), accepted.ID)
			if err != nil || done.Status != "succeeded" || done.Phase != "complete" || done.Hash != step.Hash || !reflect.DeepEqual(done.Input, step.Input) {
				t.Fatal("collector replay changed frozen responsibility", done, err)
			}
			if _, _, err = supply.LoadPoolReservation(ctx, service.State.Database(), original.ID); !errors.Is(err, sql.ErrNoRows) {
				t.Fatal("completed collector retained a warm member", err)
			}
			unchanged, err := service.OperationMonitor.GetForTenant(ctx, "tenant", original.ID)
			if err != nil || !reflect.DeepEqual(unchanged, original) {
				t.Fatal("collector rewrote original refill result", unchanged, err)
			}
		})
	}
}

func TestHavenSupplyCleanupConservesResponsibility(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, failed := range []bool{
		false,
		true,
	} {
		t.Run(map[bool]string{
			false: "ready",
			true:  "failed",
		}[failed], func(t *testing.T) {
			service, runtime, _ := testapp.GoldenSupplyFixture(t, 1)
			if failed {
				runtime.Mu.Lock()
				runtime.FailBoot = true
				runtime.Mu.Unlock()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			original, err := service.CommandAdmission.Execute(ctx, auth.Principal{
				TenantID: "tenant",
			}, "refill", workflow.Intent{
				Action:     "refill",
				SnapshotID: testapp.WarmSnapshot(t, service),
			})
			if !failed && err != nil {
				t.Fatal(err)
			}
			if failed && (err == nil || original.Status != "failed") {
				t.Fatal(original, err)
			}
			collector, err := service.SupplyCleanup.Admit(ctx, auth.Principal{
				Root:     true,
				TenantID: "tenant",
			}, "refill", supply.CleanupRequest{
				OperationID: original.ID,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = service.OperationMonitor.WaitManagement(ctx, auth.Principal{
				Root:     true,
				TenantID: "root",
			}, collector.ID); err != nil {
				reason := service.Workers.State(collector.ID).Err
				t.Fatal(reason, err)
			}
			if _, err = service.OperationMonitor.GetForTenant(ctx, "tenant", collector.ID); err == nil {
				t.Fatal("node maintenance appeared in tenant operation scope")
			}
			pool, err := supply.WarmMembers(ctx, service.State.Database())
			if err != nil {
				t.Fatal(err)
			}
			var vms, slots, storage int
			if err = service.State.Database().QueryRow("SELECT (SELECT COUNT(*) FROM vms),(SELECT SUM(sandbox_slots) FROM quota_resources),(SELECT SUM(storage_mib) FROM quota_resources)").Scan(&vms, &slots, &storage); err != nil || pool != 0 || vms != 0 || slots != 0 || storage != 192 {
				t.Fatal(pool, vms, slots, storage, err)
			}
			unchanged, err := service.OperationMonitor.GetForTenant(ctx, "tenant", original.ID)
			if err != nil || !reflect.DeepEqual(unchanged, original) {
				t.Fatal("cleanup changed original supply result", original, unchanged, err)
			}
		})
	}
}

func TestHavenSupplyCleanupFenceAndRecovery(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, boundary := range []string{
		"supply_cleanup_admitted",
		"supply_cleanup_completion_before_commit",
	} {
		t.Run(boundary, func(t *testing.T) {
			service, _, _ := testapp.GoldenSupplyFixtureWithFault(t, 1, func(point string) error {
				if point == boundary {
					return errs.ErrInterrupted
				}
				return nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			original, err := service.CommandAdmission.Execute(ctx, auth.Principal{
				TenantID: "tenant",
			}, "refill", workflow.Intent{
				Action:     "refill",
				SnapshotID: testapp.WarmSnapshot(t, service),
			})
			if err != nil {
				t.Fatal(err)
			}
			collector, err := service.SupplyCleanup.Admit(ctx, auth.Principal{
				Root:     true,
				TenantID: "root",
			}, "cleanup", supply.CleanupRequest{
				OperationID: original.ID,
			})
			if collector.ID == "" {
				t.Fatal(err)
			}
			if boundary == "supply_cleanup_admitted" {
				if !errors.Is(err, errs.ErrInterrupted) {
					t.Fatal(err)
				}
				if _, err = service.VMReclamation.AdmitRelease(ctx, machine.ReleaseRequest{
					TenantID:  "tenant",
					Key:       "bypass",
					SandboxID: original.Result.SandboxID,
				}); err == nil {
					t.Fatal("raw resource workflow passed collector fence")
				}
			} else {
				waitCtx, stop := context.WithTimeout(ctx, 10*time.Second)
				defer stop()
				for {
					done := service.Workers.Notify(collector.ID)
					worker := service.Workers.State(collector.ID)
					if !worker.Active && worker.Err != nil {
						break
					}
					select {
					case <-done:
					case <-waitCtx.Done():
						t.Fatal("cleanup interruption missing")
					}
				}
			}
			var count int
			if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind='supply_cleanup' AND cleanup_status='pending'").Scan(&count); err != nil || count != 1 {
				t.Fatal("unproved cleanup freed pool capacity", count, err)
			}
			service = testapp.ReopenCloneService(t, service, service.Options.Backend)
			if _, err = service.OperationMonitor.WaitManagement(ctx, auth.Principal{
				Root:     true,
				TenantID: "root",
			}, collector.ID); err != nil {
				t.Fatal(err)
			}
			members, err := supply.WarmMembers(ctx, service.State.Database())
			if err != nil || members != 0 {
				t.Fatal(members, err)
			}
		})
	}
}

func TestHavenSupplyCleanupRetiresFailedBuildCapture(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	var captures atomic.Int64
	runtime.Before = func(name string, _ loomtypes.Resource) error {
		if name == "capture" {
			captures.Add(1)
			return fmt.Errorf("private build capture failure")
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	original, err := service.CommandAdmission.Execute(ctx, principal, "failed-build", workflow.Intent{
		Action: "build",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
	})
	if err == nil || original.Status != "failed" {
		t.Fatal("fixture did not retain failed build", original, err)
	}
	root := auth.Principal{
		Root:     true,
		TenantID: "root",
	}
	accepted, err := service.SupplyCleanup.Admit(ctx, root, "cleanup", supply.CleanupRequest{
		OperationID: original.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.WaitManagement(ctx, root, accepted.ID); err != nil {
		t.Fatal("collector did not complete dependent stop/capture/release", err)
	}
	step, err := supply.LoadCleanup(ctx, service.State.Database(), accepted.ID)
	if err != nil || step.Status != "succeeded" || step.Phase != "complete" || len(step.Input.CaptureFailures) != 1 {
		t.Fatal("collector lost failed capture provenance", step, err)
	}
	for _, child := range []struct {
		role string
		kind string
	}{
		{"stop", "stop"},
		{"capture:" + step.Input.CaptureFailures[0].OperationID, "capture_discard"},
		{"resource", "release"},
	} {
		childOp, status, err := machine.LoadChildOperation(ctx, service.State.Database(), accepted.ID, child.role)
		if err != nil || status != "succeeded" || childOp.Kind != child.kind {
			t.Fatal("collector skipped a historical child receipt", child, childOp, status, err)
		}
	}
	var machines, storage, cleanup int
	if err = service.State.Database().QueryRow("SELECT (SELECT COUNT(*) FROM vms),(SELECT COALESCE(SUM(storage_mib),0) FROM quota_resources),(SELECT COUNT(*) FROM operation_steps WHERE cleanup_status IN ('pending','blocked','transferred'))").Scan(&machines, &storage, &cleanup); err != nil || machines != 0 || storage != 0 || cleanup != 0 {
		t.Fatal("collector did not retire completed child responsibility", machines, storage, cleanup, err)
	}
	unchanged, err := service.OperationMonitor.GetForTenant(ctx, "tenant", original.ID)
	if err != nil || !reflect.DeepEqual(unchanged, original) {
		t.Fatal("cleanup changed the failed build result", unchanged, err)
	}
	if captures.Load() != 1 || runtime.Count("launch") != 1 {
		t.Fatal("collector recaptured or recreated failed build", captures.Load(), runtime.Count("launch"))
	}
}
