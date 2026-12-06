package workflows_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestVMActivationSerializesCompetingEffects(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, action := range []string{
		"stop",
		"release",
	} {
		t.Run(action, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() {
				close(release)
			})
			var firstActivation atomic.Bool
			service, backend, _, _ := testapp.SandboxFixtureWithFault(t, func(point string) error {
				if point == "activation_admin_effect" && firstActivation.CompareAndSwap(false, true) {
					close(entered)
					<-release
					return errs.ErrInterrupted
				}
				return nil
			})
			t.Cleanup(unblock)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			principal := auth.Principal{
				TenantID: "tenant",
			}
			command := workflow.Intent{
				Action:     "claim",
				Image:      testfixture.ColdImage,
				Shape:      testfixture.ColdShape,
				TTLSeconds: 60,
			}
			claim, err := service.Sandboxes.AdmitClaim(ctx, principal, "claim", command)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("claim did not reach guest activation")
			}
			source, err := machine.LoadResourceStep(ctx, service.State.Database(), claim.ID)
			if err != nil {
				t.Fatal(err)
			}
			var competing workflow.State
			if action == "stop" {
				competing, err = service.Stops.AdmitStop(ctx, sandbox.StopRequest{
					TenantID:         principal.TenantID,
					Key:              action,
					SandboxID:        source.Input.SandboxID,
					ExpectedInstance: source.State.Witness,
				})
			} else {
				competing, err = service.VMReclamation.AdmitRelease(ctx, machine.ReleaseRequest{
					TenantID:  principal.TenantID,
					Key:       action,
					SandboxID: source.Input.SandboxID,
				})
			}
			if err != nil {
				t.Fatal(err)
			}
			other, err := service.Sandboxes.AdmitClaim(ctx, principal, "other-vm", command)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = service.OperationMonitor.Wait(ctx, principal, other.ID); err != nil {
				t.Fatalf("independent VM could not activate: %v", err)
			}
			if !service.Workers.State(competing.ID).Active || backend.Count("stop") != 0 {
				t.Fatalf("%s advanced during activation", action)
			}
			unblock()
			result, err := service.OperationMonitor.Wait(ctx, principal, competing.ID)
			if err != nil || result.Status != "succeeded" {
				t.Fatalf("%s after activation exited: %s, %v", action, result.Status, err)
			}
		})
	}
}

func TestHavenStepAdmissionAtomicity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, failure := range []string{
		"abort-quota",
		"ignore-version",
		"before-commit",
	} {
		t.Run(failure, func(t *testing.T) {
			var fault func(string) error
			if failure == "before-commit" {
				fault = func(point string) error {
					if point == "admission_before_commit" {
						return errs.ErrInterrupted
					}
					return nil
				}
			}
			service, backend := testapp.ColdService(t, fault)
			switch failure {
			case "abort-quota":
				_, err := service.State.Database().Exec("CREATE TRIGGER deny_quota BEFORE INSERT ON quota_resources BEGIN SELECT RAISE(ABORT,'fixture quota rejection'); END")
				if err != nil {
					t.Fatal(err)
				}
			case "ignore-version":
				_, err := service.State.Database().Exec("CREATE TRIGGER deny_version BEFORE INSERT ON vm_generations BEGIN SELECT RAISE(IGNORE); END")
				if err != nil {
					t.Fatal(err)
				}
			}
			tables := []string{
				"sandboxes",
				"operation_steps",
				"vms",
				"vm_generations",
				"quota_resources",
			}
			baseline := map[string]int{}
			for _, table := range tables {
				var count int
				if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
					t.Fatal(err)
				}
				baseline[table] = count
			}
			if _, err := service.Provisioning.AdmitCold(context.Background(), machine.FreshRequest{
				TenantID: "tenant",
				Key:      "atomic",
				Image:    testfixture.ColdImage,
				Shape:    testfixture.ColdShape,
			}); err == nil {
				t.Fatal("failed admission reported success")
			}
			for _, table := range tables {
				var count int
				if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil || count != baseline[table] {
					t.Fatalf("partial admission in %s: %d %v", table, count, err)
				}
			}
			var operations int
			if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM operations WHERE idem_key='atomic'").Scan(&operations); err != nil || operations != 0 {
				t.Fatal("rejected operation persisted", operations, err)
			}
			if backend.Count("prepare") != 0 || backend.Count("launch") != 0 {
				t.Fatal("external effect preceded admission commit")
			}
		})
	}
	t.Run("committed-before-effects", func(t *testing.T) {
		service, backend := testapp.ColdService(t, nil)
		backend.Before = func(_ string, resource loomtypes.Resource) error {
			if !service.State.Database().WriteLockFree() {
				return fmt.Errorf("effect held the global database writer lock")
			}
			var count int
			if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM vms v JOIN vm_generations g ON g.vm_id=v.id WHERE v.id=? AND g.instance=?", resource.VMID, resource.Instance).Scan(&count); err != nil {
				return err
			}
			if count != 1 {
				return fmt.Errorf("effect did not have a committed candidate")
			}
			return nil
		}
		operation := testfixture.ColdClaim(t, service, "committed")
		step := testutil.AwaitColdWorker(t, service, operation.ID)
		if step.Status != "succeeded" {
			t.Fatal("cold step did not complete", step.State)
		}
		coldResponsibility(t, service, operation, true)
		original, err := service.Provisioning.AdmitCold(context.Background(), machine.FreshRequest{
			TenantID: "tenant",
			Key:      "committed",
			Image:    testfixture.ColdImage,
			Shape:    testfixture.ColdShape,
		})
		if err != nil || original.ID != operation.ID {
			t.Fatal("same-key replay lost original admission", err)
		}
		if _, err = service.Provisioning.AdmitCold(context.Background(), machine.FreshRequest{
			TenantID: "tenant",
			Key:      "committed",
			Image:    testfixture.ColdImage,
			Shape: types.Shape{
				VCPUs:     2,
				MemoryMiB: 128,
				DiskMiB:   64,
			},
		}); err == nil {
			t.Fatal("same key changed its request")
		}
	})
}

func TestHavenStepCrashRecovery(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, point := range []string{
		"admission_committed",
		"step_prepare_intent",
		"effect_prepared",
		"step_launch_intent",
		"effect_launched",
		"step_launched",
		"step_booted",
		"step_agent_ready",
		"completion_before_commit",
		"step_completed",
	} {
		t.Run(point, func(t *testing.T) {
			service, backend := testapp.ColdService(t, func(candidate string) error {
				if candidate == point {
					return errs.ErrInterrupted
				}
				return nil
			})
			operation := testfixture.ColdClaim(t, service, "recover")
			if point != "admission_committed" {
				testutil.AwaitColdWorker(t, service, operation.ID)
			}
			before, err := machine.LoadResourceStep(context.Background(), service.State.Database(), operation.ID)
			if err != nil {
				t.Fatal(err)
			}
			if backend.Count("launch") > 0 {
				file, err := os.OpenFile(before.Input.Resource.Disk, os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				_, writeErr := file.WriteAt([]byte("guest writes survive"), 0)
				if err = errors.Join(writeErr, file.Close()); err != nil {
					t.Fatal(err)
				}
			}
			service = testapp.ReopenCloneService(t, service, backend)
			after := testutil.AwaitColdWorker(t, service, operation.ID)
			if after.Status != "succeeded" || after.State.Witness != before.Input.Resource.Instance || after.Input.Resource.VMID != before.Input.Resource.VMID || backend.Count("launch") != 1 {
				t.Fatalf("recovery allocated another candidate: before=%+v after=%+v launches=%d", before.Input.Resource, after.State, backend.Count("launch"))
			}
			if point == "effect_launched" || point == "step_launched" || point == "step_booted" || point == "step_agent_ready" || point == "completion_before_commit" || point == "step_completed" {
				file, err := os.Open(after.Input.Resource.Disk)
				if err != nil {
					t.Fatal(err)
				}
				data := make([]byte, len("guest writes survive"))
				_, readErr := file.ReadAt(data, 0)
				err = errors.Join(readErr, file.Close())
				if err != nil || string(data) != "guest writes survive" {
					t.Fatal("running disk was rebuilt during replay", err)
				}
			}
			coldResponsibility(t, service, operation, true)
		})
	}
}

func TestHavenInstanceAtomicCompletion(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, write := range []struct {
		name      string
		event     string
		table     string
		condition string
	}{
		{"vm", "UPDATE", "vms", "NEW.state='running'"},
		{"instance", "UPDATE", "vm_generations", "NEW.observation_hash IS NOT NULL"},
		{"sandbox", "UPDATE", "sandboxes", "NEW.instance!=''"},
		{"disk", "INSERT", "quota_resources", "NEW.kind='vm_disk'"},
		{"pending-cost", "DELETE", "quota_resources", "OLD.kind='pending_storage'"},
		{"witness", "UPDATE", "operation_steps", "NEW.status='succeeded'"},
		{"parent", "UPDATE", "operations", "CAST(NEW.result AS TEXT) LIKE '%resource_ready%'"},
	} {
		for _, mode := range []string{
			"ABORT,'fixture completion rejection'",
			"IGNORE",
		} {
			t.Run(write.name+"/"+strings.Split(mode, ",")[0], func(t *testing.T) {
				service, backend := testapp.ColdService(t, nil)
				statement := fmt.Sprintf("CREATE TRIGGER reject_completion BEFORE %s ON %s WHEN %s BEGIN SELECT RAISE(%s); END", write.event, write.table, write.condition, mode)
				if _, err := service.State.Database().Exec(statement); err != nil {
					t.Fatal(err)
				}
				operation := testfixture.ColdClaim(t, service, "completion")
				step := testutil.AwaitColdWorker(t, service, operation.ID)
				if step.Status != "running" || step.State.Phase != "agent_ready" || step.State.Witness != "" {
					t.Fatalf("rejected SQL published a terminal witness: %+v", step.State)
				}
				coldResponsibility(t, service, operation, false)
				var ready int
				if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM vm_generations WHERE observation_hash IS NOT NULL").Scan(&ready); err != nil || ready != 0 {
					t.Fatal("instance became ready outside completion transaction", ready, err)
				}
				if backend.Count("launch") != 1 {
					t.Fatal("fixture did not reach the actual host effect")
				}
				if _, err := service.State.Database().Exec("DROP TRIGGER reject_completion"); err != nil {
					t.Fatal(err)
				}
				service = testapp.ReopenCloneService(t, service, backend)
				step = testutil.AwaitColdWorker(t, service, operation.ID)
				if step.Status != "succeeded" || backend.Count("launch") != 1 {
					t.Fatal("result commit retry relaunched the VM", step.State)
				}
				coldResponsibility(t, service, operation, true)
			})
		}
	}
}

func TestHavenTerminalResultImmutable(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, backend := testapp.ColdService(t, nil)
	backend.FailBoot = true
	failed := testfixture.ColdClaim(t, service, "failed")
	step := testutil.AwaitColdWorker(t, service, failed.ID)
	if step.Status != "failed" || step.State.Witness != "" {
		t.Fatal("failure fabricated a witness")
	}
	original, err := service.OperationMonitor.GetForTenant(context.Background(), "tenant", failed.ID)
	if err != nil || original.Status != "failed" {
		t.Fatal("original failure not fixed", err)
	}
	originalBytes := workflow.Encode(original)
	backend.Mu.Lock()
	backend.FailBoot = false
	backend.Mu.Unlock()
	service = testapp.ReopenCloneService(t, service, backend)
	replayed, err := service.Provisioning.AdmitCold(context.Background(), machine.FreshRequest{
		TenantID: "tenant",
		Key:      "failed",
		Image:    testfixture.ColdImage,
		Shape:    testfixture.ColdShape,
	})
	if err != nil || !bytes.Equal(workflow.Encode(replayed), originalBytes) || backend.Count("launch") != 1 {
		t.Fatal("failed key was re-executed or enriched", err)
	}
	if _, err = service.VMReclamation.AdmitRelease(context.Background(), machine.ReleaseRequest{
		TenantID:  "tenant",
		Key:       "unproved-delete",
		SandboxID: failed.Result.SandboxID,
	}); err == nil {
		t.Fatal("failed candidate supplied deletion authority")
	}
	coldResponsibility(t, service, failed, false)
	current := testfixture.ColdClaim(t, service, "new-generation")
	good := testutil.AwaitColdWorker(t, service, current.ID)
	if good.Status != "succeeded" {
		t.Fatal("new request did not complete", good.State)
	}
	witnessBefore, err := machine.LoadResourceStep(context.Background(), service.State.Database(), current.ID)
	if err != nil {
		t.Fatal(err)
	}
	service = testapp.ReopenCloneServiceWithFault(t, service, backend, func(point string) error {
		if point == "release_admitted" {
			return errs.ErrInterrupted
		}
		return nil
	})
	release, err := service.VMReclamation.AdmitRelease(context.Background(), machine.ReleaseRequest{
		TenantID:  "tenant",
		Key:       "release",
		SandboxID: current.Result.SandboxID,
	})
	if !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal("cleanup was not paused after its durable admission", err)
	}
	parentFailure, err := service.OperationMonitor.GetForTenant(context.Background(), "tenant", current.ID)
	if err != nil || parentFailure.Status != "failed" {
		t.Fatal("released parent was not fixed before cleanup", err)
	}
	parentFailureBytes := workflow.Encode(parentFailure)
	service = testapp.ReopenCloneService(t, service, backend)
	deleted := testutil.AwaitColdWorker(t, service, release.ID)
	if deleted.Status != "succeeded" {
		t.Fatal("release did not retire its own responsibility", deleted.State)
	}
	parentAfterCleanup, err := service.OperationMonitor.GetForTenant(context.Background(), "tenant", current.ID)
	if err != nil || !bytes.Equal(workflow.Encode(parentAfterCleanup), parentFailureBytes) {
		t.Fatal("independent cleanup rewrote its failed parent's public result", err)
	}
	witnessAfter, err := machine.LoadResourceStep(context.Background(), service.State.Database(), current.ID)
	if err != nil || !bytes.Equal(workflow.Encode(witnessBefore), workflow.Encode(witnessAfter)) {
		t.Fatal("cleanup rewrote historical generation proof", err)
	}
	old, err := service.OperationMonitor.GetForTenant(context.Background(), "tenant", failed.ID)
	if err != nil || !bytes.Equal(workflow.Encode(old), originalBytes) {
		t.Fatal("another generation/cleanup changed original failure", err)
	}
	var held int64
	if err = service.State.Database().QueryRow("SELECT COALESCE(SUM(storage_mib),0) FROM quota_resources WHERE tenant_id='tenant'").Scan(&held); err != nil || held != 64 {
		t.Fatal("cleanup refunded unrelated unknown allocation", held, err)
	}
	cached, err := service.VMReclamation.AdmitRelease(context.Background(), machine.ReleaseRequest{
		TenantID:  "tenant",
		Key:       "release",
		SandboxID: current.Result.SandboxID,
	})
	if err != nil || cached.ID != release.ID || cached.Status != "succeeded" {
		t.Fatal("release terminal result was not replayed", err)
	}
}

func TestHavenStepReleaseRecovery(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, point := range []string{
		"release_admitted",
		"effect_stopped",
		"effect_removed",
		"deletion_intent",
		"release_unlinked",
		"effect_files_removed",
		"release_completion_before_commit",
	} {
		t.Run(point, func(t *testing.T) {
			var armed bool
			service, backend := testapp.ColdService(t, func(candidate string) error {
				if armed && candidate == point {
					return errs.ErrInterrupted
				}
				return nil
			})
			claim := testfixture.ColdClaim(t, service, "claim")
			if step := testutil.AwaitColdWorker(t, service, claim.ID); step.Status != "succeeded" {
				t.Fatal(step.State)
			}
			armed = true
			release, err := service.VMReclamation.AdmitRelease(context.Background(), machine.ReleaseRequest{
				TenantID:  "tenant",
				Key:       "release",
				SandboxID: claim.Result.SandboxID,
			})
			if err != nil && !errors.Is(err, errs.ErrInterrupted) {
				t.Fatal(err)
			}
			if point != "release_admitted" {
				testutil.AwaitColdWorker(t, service, release.ID)
			}
			var storage int64
			if err = service.State.Database().QueryRow("SELECT SUM(storage_mib) FROM quota_resources WHERE tenant_id='tenant'").Scan(&storage); err != nil || storage != 64 {
				t.Fatal("incomplete deletion refunded charge", storage, err)
			}
			service = testapp.ReopenCloneService(t, service, backend)
			step := testutil.AwaitColdWorker(t, service, release.ID)
			if step.Status != "succeeded" {
				t.Fatal("release did not resume original cleanup", step.State)
			}
			var remaining int
			if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM quota_resources").Scan(&remaining); err != nil || remaining != 0 {
				t.Fatal("trusted cleanup did not retire responsibility", remaining, err)
			}
			if backend.Count("launch") != 1 {
				t.Fatal("cleanup started another VM")
			}
		})
	}
}

func TestHavenStepReleasePreservesReplacedDisk(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, backend := testapp.ColdService(t, func(point string) error {
		if point == "release_admitted" {
			return errs.ErrInterrupted
		}
		return nil
	})
	claim := testfixture.ColdClaim(t, service, "claim")
	cold := testutil.AwaitColdWorker(t, service, claim.ID)
	if cold.Status != "succeeded" {
		t.Fatal(cold.State)
	}
	release, err := service.VMReclamation.AdmitRelease(context.Background(), machine.ReleaseRequest{
		TenantID:  "tenant",
		Key:       "release",
		SandboxID: claim.Result.SandboxID,
	})
	if !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal("release was not frozen before side effects", err)
	}
	disk := cold.Input.Resource.Disk
	if err = os.Rename(disk, filepath.Join(t.TempDir(), "original-disk")); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(disk, []byte("unknown replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	service = testapp.ReopenCloneService(t, service, backend)
	step := testutil.AwaitColdWorker(t, service, release.ID)
	if step.Status == "succeeded" {
		t.Fatal("unproved replacement was reclaimed")
	}
	data, err := os.ReadFile(disk)
	if err != nil || string(data) != "unknown replacement" {
		t.Fatal("replacement file changed", err)
	}
	var storage int64
	if err = service.State.Database().QueryRow("SELECT SUM(storage_mib) FROM quota_resources").Scan(&storage); err != nil || storage != 64 {
		t.Fatal("uncertain replacement retired its charge", storage, err)
	}
}

func TestHavenInstanceRejectsLateCompletionAfterOwnershipChange(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, change := range []string{
		"vm-owner",
		"current-instance",
		"resource-version",
	} {
		t.Run(change, func(t *testing.T) {
			service, backend := testapp.ColdService(t, func(point string) error {
				if point == "step_agent_ready" {
					return errs.ErrInterrupted
				}
				return nil
			})
			claim := testfixture.ColdClaim(t, service, "late")
			before := testutil.AwaitColdWorker(t, service, claim.ID)
			switch change {
			case "vm-owner":
				// A separate terminal operation is a valid foreign owner that
				// the late worker must reject.
				ctx := t.Context()
				tx, err := service.State.Database().BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				operations := workflow.NewRepositoryInTx(tx)
				foreign := workflow.NewID("op-")
				if err := operations.RecordAdmission(ctx, workflow.Admission{
					ID:        foreign,
					ScopeKind: "node",
					ScopeID:   "",
					Key:       "foreign-owner",
					Request: workflow.Request{
						Action: "gc",
						GC:     &types.GCOptions{},
					},
					Result: workflow.Result{
						SandboxID: claim.Result.SandboxID,
					},
				}); err != nil {
					t.Fatal(err)
				}
				if err := operations.MarkSucceeded(ctx, foreign); err != nil {
					t.Fatal(err)
				}
				if _, err := tx.ExecContext(ctx, "UPDATE vms SET operation_id=? WHERE id=?", foreign, before.Candidate); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			case "current-instance":
				if _, err := service.State.Database().Exec("UPDATE vms SET current_instance=? WHERE id=?", workflow.NewID("run-"), before.Candidate); err != nil {
					t.Fatal(err)
				}
			case "resource-version":
				if _, err := service.State.Database().Exec("UPDATE vm_generations SET instance=? WHERE vm_id=?", workflow.NewID("run-"), before.Candidate); err != nil {
					t.Fatal(err)
				}
			}
			agents := backend.Count("agent")
			service = testapp.ReopenCloneService(t, service, backend)
			after := testutil.AwaitColdWorker(t, service, claim.ID)
			if after.Status == "succeeded" || after.State.Witness != "" || after.Input.Resource.Instance != before.Input.Resource.Instance {
				t.Fatal("late worker completed another owner/instance", after.State)
			}
			if backend.Count("launch") != 1 || backend.Count("agent") != agents || backend.Count("stop") != 0 || backend.Count("remove") != 0 {
				t.Fatal("stale ownership caused another host effect")
			}
			result, err := service.OperationMonitor.GetForTenant(context.Background(), "tenant", claim.ID)
			if err != nil || result.Result.ResourceReady {
				t.Fatal("current state backfilled a historical delivery proof", err)
			}
			coldResponsibility(t, service, claim, false)
		})
	}
}

func coldResponsibility(t *testing.T, service *application.App, acceptedOperation workflow.State, witness bool) {
	t.Helper()
	var slots, storage, pending, disks int64
	if err := service.State.Database().QueryRow("SELECT COALESCE(SUM(sandbox_slots),0),COALESCE(SUM(storage_mib),0),COALESCE(SUM(kind='pending_storage'),0),COALESCE(SUM(kind='vm_disk'),0) FROM quota_resources WHERE source_operation_id=?", acceptedOperation.ID).Scan(&slots, &storage, &pending, &disks); err != nil {
		t.Fatal(err)
	}
	if slots != 1 || storage != 64 || witness && (pending != 0 || disks != 1) || !witness && (pending != 1 || disks != 0) {
		t.Fatalf("responsibility changed without handoff: slots=%d storage=%d pending=%d disks=%d", slots, storage, pending, disks)
	}
	step, err := machine.LoadResourceStep(context.Background(), service.State.Database(), acceptedOperation.ID)
	if err != nil {
		t.Fatal(err)
	}
	if witness != (step.State.Witness != "") || witness != (step.Status == "succeeded") {
		t.Fatalf("witness and step completion disagree: %+v", step.State)
	}
	var phase, instance string
	if err := service.State.Database().QueryRow("SELECT state,current_instance FROM vms WHERE id=?", acceptedOperation.Result.VMID).Scan(&phase, &instance); err != nil {
		t.Fatal(err)
	}
	if witness && (phase != "running" || instance != step.State.Witness) || !witness && phase == "running" {
		t.Fatal("VM and witness were not published together")
	}
	var sandboxState string
	if err := service.State.Database().QueryRow("SELECT state FROM sandboxes WHERE id=?", acceptedOperation.Result.SandboxID).Scan(&sandboxState); err != nil {
		t.Fatal(err)
	}
	if sandboxState != "provisioning" {
		t.Fatal("System ready was incorrectly published as sandbox delivery")
	}
	sandboxView, err := sandbox.LoadSandbox(context.Background(), service.State.Database(), acceptedOperation.Result.SandboxID, "tenant")
	if err != nil || witness && sandboxView.Instance != step.State.Witness || !witness && sandboxView.Instance != "" {
		t.Fatal("sandbox instance handoff was not atomic", err)
	}
	// The resource step fixes the VM and image identity, the current generation
	// answers for that image and the provisioning sandbox is the only VM owner.
	// Completion adds the witness instead of rewriting a generic reference set.
	var stepImage, generationImage, owners int
	if err := service.State.Database().QueryRow(`SELECT
		(SELECT COUNT(*) FROM operation_steps WHERE operation_id=? AND step_key='resource' AND candidate_resource_id=? AND image_digest<>''),
		(SELECT COUNT(*) FROM vms v JOIN operation_steps s ON s.operation_id=v.generation_operation_id AND s.step_key='resource' WHERE v.id=? AND s.image_digest<>''),
		(SELECT COUNT(*) FROM sandboxes WHERE vm_id=? AND state<>'terminated')`,
		acceptedOperation.ID, acceptedOperation.Result.VMID,
		acceptedOperation.Result.VMID,
		acceptedOperation.Result.VMID).Scan(&stepImage, &generationImage, &owners); err != nil {
		t.Fatal(err)
	}
	if stepImage != 1 || generationImage != 1 || owners != 1 {
		t.Fatal("physical responsibility diverged from business rows", stepImage, generationImage, owners)
	}
}
