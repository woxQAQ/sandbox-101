package workflows_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/supply"
)

func TestHavenRefillConservesPoolOccupation(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := testapp.GoldenSupplyFixture(t, 1)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", operation.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	})
	if err != nil {
		reason := service.Workers.State(refill.ID).Err
		t.Fatal(refill, reason, err)
	}
	usage, err := quota.TenantUsage(ctx, service.State.Database(), principal.TenantID)
	if err != nil || usage.Slots != 0 || usage.StorageMiB != 256 {
		t.Fatal("ready warm VM has unexpected tenant cost", usage, err)
	}
	reservation, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), refill.ID)
	if err != nil || status != "ready" || reservation.VMID != refill.Result.VMID {
		t.Fatal("refill did not publish its reserved VM", reservation.VMID, status, err)
	}
	warm, err := (supply.ResourceUsage{}).PoolSnapshotUsers(ctx, service.State.Database(), reservation.TenantID, reservation.SnapshotID)
	if err != nil || warm != 1 {
		t.Fatal("unexpected number of warm VMs for the golden snapshot", warm, err)
	}
	runtime.Mu.Lock()
	launches := runtime.Counts["launch"]
	runtime.Mu.Unlock()
	exhausted, err := service.Supply.AdmitRefill(ctx, principal, "full", operation.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	})
	if err != nil || exhausted.Status != "failed" {
		t.Fatal(exhausted, err)
	}
	runtime.Mu.Lock()
	after := runtime.Counts["launch"]
	runtime.Mu.Unlock()
	if after != launches {
		t.Fatal("full pool launched another resource")
	}
	service = testapp.ReopenCloneService(t, service, service.Options.Backend)
	if _, err = service.Supply.AdmitRefill(ctx, principal, "backoff", operation.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	}); err == nil {
		t.Fatal("durable failure backoff reset after restart")
	}
}

func TestHavenRestartRetiresUnclaimedWarmMember(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, scenario := range []struct {
		name        string
		refuseFirst bool
	}{
		{"normal", false},
		{"cleanup admission rolled back", true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			service, _, _ := testapp.GoldenSupplyFixture(t, 1)
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			first, err := service.CommandAdmission.Execute(ctx, principal, "refill", operation.Intent{
				Action:     "refill",
				SnapshotID: testapp.WarmSnapshot(t, service),
			})
			if err != nil || first.Status != "succeeded" {
				t.Fatal(first, err)
			}
			// A new process has an empty ready queue: the known unclaimed member is
			// retired through trusted cleanup and refill restarts from configuration.
			var refused atomic.Bool
			service = testapp.ReopenCloneServiceWithFault(t, service, service.Options.Backend, func(point string) error {
				if scenario.refuseFirst && point == "supply_cleanup_admission_before_commit" && refused.CompareAndSwap(false, true) {
					return errs.ErrInterrupted
				}
				return nil
			})
			if scenario.refuseFirst {
				_, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), first.ID)
				if !refused.Load() || err != nil || status != "ready" {
					t.Fatalf("refused cleanup did not retain the original refill: status=%q err=%v", status, err)
				}
			}
			deadline := time.Now().Add(15 * time.Second)
			for {
				if err = service.Reconcile.RunOnce(ctx); err != nil {
					t.Fatal(err)
				}
				warm, err := (supply.ResourceUsage{}).PoolSnapshotUsers(ctx, service.State.Database(), "tenant", testapp.WarmSnapshot(t, service))
				if err != nil {
					t.Fatal(err)
				}
				_, status, lookup := supply.LoadPoolReservation(ctx, service.State.Database(), first.ID)
				if warm == 1 && errors.Is(lookup, sql.ErrNoRows) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("restart did not retire and refill the unclaimed member: warm=%d status=%q err=%v", warm, status, lookup)
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
}

func TestHavenRestartWithRemovedTargetFinishesPendingRefill(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, boundary := range []string{
		"admission_committed",
		"warm_publication_before_commit",
	} {
		t.Run(boundary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var interrupt atomic.Bool
			service, _, _ := testapp.GoldenSupplyFixtureWithFault(t, 1, func(point string) error {
				if point == boundary && interrupt.CompareAndSwap(true, false) {
					return errs.ErrInterrupted
				}
				return nil
			})
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			snapshot := testapp.WarmSnapshot(t, service)
			interrupt.Store(true)
			refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", operation.Intent{
				Action:     "refill",
				SnapshotID: snapshot,
			})
			if !errors.Is(err, errs.ErrInterrupted) || refill.ID == "" {
				t.Fatal("refill did not interrupt", refill, err)
			}
			before, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), refill.ID)
			if err != nil || status != "pending" || before.VMID == "" {
				t.Fatal("interrupted refill lost its clone", before, status, err)
			}
			service = testapp.ReopenWithWarmTargets(t, service, nil)
			finished, err := service.OperationMonitor.Wait(ctx, principal, refill.ID)
			if err != nil || finished.Status != "succeeded" || finished.Result.VMID != before.VMID {
				t.Fatal("refill did not complete with its admitted clone", finished, err)
			}
			ready, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), refill.ID)
			if err != nil || status != "ready" || ready.Source != before.Source || ready.Instance == "" {
				t.Fatal("obsolete publication lost warm custody", ready, status, err)
			}
			if boundary == "warm_publication_before_commit" && ready.Instance != before.Instance {
				t.Fatal("restart replaced the committed clone witness", before.Instance, ready.Instance)
			}
			claim, err := service.CommandAdmission.Execute(ctx, principal, "claim", operation.Intent{
				Action:     "claim",
				SnapshotID: snapshot,
			})
			if err != nil || claim.Result.VMID == ready.VMID {
				t.Fatal("claim selected the removed pool or failed to clone", claim, err)
			}
			if boundary == "warm_publication_before_commit" {
				// Crash after the refill commit and before cleanup admission.
				service = testapp.ReopenWithWarmTargets(t, service, nil)
			} else if err = service.Reconcile.RunOnce(ctx); err != nil {
				t.Fatal(err)
			}
			cleanup := waitRestartCleanup(t, ctx, service, refill.ID)
			if cleanup.Input.Pool == nil || *cleanup.Input.Pool != ready || cleanup.Input.Source.State.Witness != ready.Instance {
				t.Fatal("cleanup did not retain the successful clone witness", cleanup.Input.Pool)
			}
			usage, err := quota.TenantUsage(ctx, service.State.Database(), principal.TenantID)
			if err != nil || usage.Slots != 1 || usage.StorageMiB != 256 {
				t.Fatal("expected only the golden snapshot and the claimed clone to remain charged", usage, err)
			}
		})
	}
}

func TestHavenRestartRetriesOnlyOriginalWarmIDs(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	service, _, _ := testapp.GoldenSupplyFixture(t, 2)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	refill := operation.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	}
	original, err := service.CommandAdmission.Execute(ctx, principal, "original", refill)
	if err != nil {
		t.Fatal(err)
	}
	var refuseCleanup, interruptCold atomic.Bool
	refuseCleanup.Store(true)
	service = testapp.ReopenCloneServiceWithFault(t, service, service.Options.Backend, func(point string) error {
		switch point {
		case "supply_cleanup_admission_before_commit":
			if refuseCleanup.Load() {
				return errs.ErrInterrupted
			}
		case "admission_committed":
			if interruptCold.Load() {
				return errs.ErrInterrupted
			}
		}
		return nil
	})
	fresh, err := service.CommandAdmission.Execute(ctx, principal, "new", refill)
	if err != nil {
		t.Fatal(err)
	}
	// Reading the new member's supply input now fails. It still holds its VM
	// and quota, but it is outside the restart cleanup snapshot.
	if _, err = service.State.Database().ExecContext(ctx, "UPDATE operation_steps SET input_hash='unreadable' WHERE step_key='supply' AND operation_id=?", fresh.ID); err != nil {
		t.Fatal(err)
	}
	interruptCold.Store(true)
	cold, err := service.Provisioning.AdmitCold(ctx, machine.FreshRequest{
		TenantID: principal.TenantID,
		Key:      "unrelated",
		Image:    testfixture.ColdImage,
		Shape:    testfixture.ColdShape,
	})
	if !errors.Is(err, errs.ErrInterrupted) || cold.ID == "" {
		t.Fatal("cold operation did not stop after admission", cold, err)
	}
	if err = service.Reconcile.ResumePending(); err != nil {
		t.Fatal(err)
	}
	if step := testutil.AwaitColdWorker(t, service, cold.ID); step.Status != "succeeded" || step.State.Witness == "" {
		t.Fatal("deferred cleanup blocked the cold resource step", step.Status, step.State, service.Workers.State(cold.ID).Err)
	}
	refuseCleanup.Store(false)
	if err = service.Reconcile.ResumePending(); err != nil {
		t.Fatal(err)
	}
	waitRestartCleanup(t, ctx, service, original.ID)
	var retained string
	if err = service.State.Database().QueryRowContext(ctx, "SELECT refill_operation_id FROM unclaimed_warm_members WHERE vm_id=?", fresh.Result.VMID).Scan(&retained); err != nil || retained != fresh.ID {
		t.Fatal("retry lost the new member's warm custody", retained, err)
	}
}

func TestHavenFailedRefillRetainsPoolSlot(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := testapp.GoldenSupplyFixture(t, 1)
	runtime.Mu.Lock()
	runtime.FailBoot = true
	runtime.Mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	failed, err := service.CommandAdmission.Execute(ctx, authorization.Principal{
		TenantID: "tenant",
	}, "refill", operation.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	})
	if err == nil || failed.Status != "failed" {
		t.Fatal(failed, err)
	}
	reservation, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), failed.ID)
	if err != nil || status != "cleanup" {
		t.Fatal("failed refill lost its cleanup reservation", status, err)
	}
	warm, err := (supply.ResourceUsage{}).PoolSnapshotUsers(ctx, service.State.Database(), reservation.TenantID, reservation.SnapshotID)
	if err != nil || warm != 0 {
		t.Fatal("failed refill published a warm VM", warm, err)
	}
	usage, err := quota.TenantUsage(ctx, service.State.Database(), reservation.TenantID)
	if err != nil || usage.Slots != 0 {
		t.Fatal("failed refill charged a sandbox slot", usage, err)
	}
}

func TestHavenBuildWarmupCrashDoesNotReplay(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, guest, _ := testapp.SandboxFixtureWithBackend(t, func(point string) error {
		if point == "build_warmup_intent" {
			return errs.ErrInterrupted
		}
		return nil
	}, testfixture.RestorableBackend)
	var executions atomic.Int64
	guest.Before = func(name string, _ loomtypes.Resource) error {
		if name == "exec" {
			executions.Add(1)
		}
		return nil
	}
	acceptedRecord, err := service.Supply.AdmitBuild(context.Background(), authorization.Principal{
		TenantID: "tenant",
	}, "build", operation.Intent{
		Action: "build",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
		Warmup: "printf fixture",
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		worker := service.Workers.State(acceptedRecord.ID)
		active, reason := worker.Active, worker.Err
		if !active && reason != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("build interruption missing")
		}
		time.Sleep(time.Millisecond)
	}
	service = testapp.ReopenCloneService(t, service, service.Options.Backend)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	failed, err := service.OperationMonitor.Wait(ctx, authorization.Principal{
		TenantID: "tenant",
	}, acceptedRecord.ID)
	if err == nil || failed.Status != "failed" || executions.Load() != 0 {
		t.Fatal(fmt.Sprint(failed), err, executions.Load())
	}
	var slots int
	if err = service.State.Database().QueryRow("SELECT SUM(sandbox_slots) FROM quota_resources").Scan(&slots); err != nil || slots != 1 {
		t.Fatal("unknown warmup discarded build responsibility", slots, err)
	}
}

func TestHavenBuildPublishesSnapshotWithoutReplacingFailures(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, scenario := range []struct {
		name            string
		status          string
		provisionSource string
	}{
		{"failed", "failed", "cold"},
		{"succeeded", "succeeded", "golden"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			building, resume := make(chan struct{}), make(chan struct{})
			service, _, _, _ := testapp.SandboxFixtureWithBackend(t, func(point string) error {
				if point != "build_warmup_done" {
					return nil
				}
				close(building)
				select {
				case <-resume:
					if scenario.name == "failed" {
						return fmt.Errorf("fixture rejected golden build")
					}
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}, testfixture.RestorableBackend)
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			build, err := service.Supply.AdmitBuild(ctx, principal, "rolling-build", operation.Intent{
				Action: "build",
				Image:  testfixture.ColdImage,
				Shape:  testfixture.ColdShape,
			})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-building:
			case <-ctx.Done():
				t.Fatal("build did not reach warmup", ctx.Err())
			}
			claim := func(key, wantSource string, command operation.Intent) {
				t.Helper()
				accepted, err := service.CommandAdmission.Execute(ctx, principal, key, command)
				if err != nil {
					t.Fatal(key, err)
				}
				ready, err := service.Dataplane.AdmitData(ctx, principal, accepted.Result.SandboxID)
				if err != nil || ready.ProvisionSource != wantSource {
					t.Fatalf("%s: provision source %q, want %q: %v", key, ready.ProvisionSource, wantSource, err)
				}
			}
			cold := operation.Intent{
				Action: "claim",
				Image:  testfixture.ColdImage,
				Shape:  testfixture.ColdShape,
				Policy: egress.Policy{
					Mode: "none",
				},
			}
			claim("during-build", "cold", cold)
			close(resume)
			finished, err := service.OperationMonitor.Wait(ctx, principal, build.ID)
			if finished.Status != scenario.status || (err != nil) != (scenario.status == "failed") {
				t.Fatal("unexpected build outcome", finished.Status, err)
			}
			if scenario.status == "failed" {
				claim("after-failed-build", "cold", cold)
				return
			}
			claim("after-build", scenario.provisionSource, operation.Intent{
				Action:     "claim",
				SnapshotID: finished.Result.CheckpointID,
				Policy: egress.Policy{
					Mode: "none",
				},
			})
		})
	}
}

func TestHavenBuildAndSnapshotClaim(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	acceptedRecord, err := service.CommandAdmission.Execute(ctx, principal, "build", operation.Intent{
		Action: "build",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
		Warmup: "printf fixture",
	})
	if err != nil {
		reason := service.Workers.State(acceptedRecord.ID).Err
		t.Fatal(acceptedRecord, reason, err)
	}
	published, err := machine.SnapshotPublished(ctx, service.State.Database(), principal.TenantID, acceptedRecord.Result.CheckpointID)
	if err != nil || !published || acceptedRecord.Result.SnapshotID != acceptedRecord.Result.CheckpointID {
		t.Fatal("build did not publish its snapshot", acceptedRecord.Result, published, err)
	}
	var vms, slots, storage int
	if err = service.State.Database().QueryRow("SELECT (SELECT COUNT(*) FROM vms),(SELECT SUM(sandbox_slots) FROM quota_resources),(SELECT SUM(storage_mib) FROM quota_resources)").Scan(&vms, &slots, &storage); err != nil || vms != 0 || slots != 0 || storage != 192 {
		t.Fatal(vms, slots, storage, err)
	}
	claim, err := service.CommandAdmission.Execute(ctx, principal, "golden-claim", operation.Intent{
		Action:     "claim",
		SnapshotID: acceptedRecord.Result.CheckpointID,
		Policy: egress.Policy{
			Mode: "none",
		},
	})
	if err != nil {
		t.Fatal(claim, err)
	}
	sandbox, err := service.Dataplane.AdmitData(ctx, principal, claim.Result.SandboxID)
	if err != nil || sandbox.State != "running" || sandbox.Image != testfixture.ColdImage {
		t.Fatal(sandbox, err)
	}
}

func waitRestartCleanup(t *testing.T, ctx context.Context, service *application.App, refillID string) supply.SupplyCleanupStep {
	t.Helper()
	var cleanupID string
	if err := service.State.Database().QueryRowContext(ctx, "SELECT id FROM operations WHERE scope_kind='node' AND idem_key=?", "warm-restart:"+refillID).Scan(&cleanupID); err != nil {
		t.Fatal("restart did not admit cleanup", err)
	}
	if _, err := service.OperationMonitor.WaitManagement(ctx, authorization.Principal{
		Root: true,
	}, cleanupID); err != nil {
		t.Fatal(err)
	}
	step, err := supply.LoadSupplyCleanup(ctx, service.State.Database(), cleanupID)
	if err != nil || step.Input.Original.OperationID != refillID || step.Phase != "complete" {
		t.Fatal("restart cleanup did not retire the original refill", step.Phase, err)
	}
	return step
}
