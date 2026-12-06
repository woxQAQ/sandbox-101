package workflows_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/image"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
)

func TestHavenStepConcurrentReplayAndCancellation(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, backend := testapp.ColdService(t, faults.Check)
	ids := make(chan string, 16)
	var workers sync.WaitGroup
	for range 16 {
		workers.Go(func() {
			operation, err := service.Provisioning.AdmitCold(context.Background(), machine.FreshRequest{
				TenantID: "tenant",
				Key:      "concurrent",
				Image:    testfixture.ColdImage,
				Shape:    testfixture.ColdShape,
			})
			if err != nil {
				t.Error(err)
				return
			}
			ids <- operation.ID
		})
	}
	workers.Wait()
	close(ids)
	var first string
	for id := range ids {
		if first == "" {
			first = id
		}
		if id != first {
			t.Fatal("same key allocated multiple operations")
		}
	}
	if first == "" {
		t.Fatal("no operation admitted")
	}
	if step := testutil.AwaitColdWorker(t, service, first); step.Status != "succeeded" || backend.Count("launch") != 1 {
		t.Fatal("concurrent replay duplicated effects", step.State)
	}

	ctx, cancel := context.WithCancel(context.Background())
	faults.Set(func(point string) error {
		if point == "admission_committed" {
			cancel()
		}
		return nil
	})
	operation, err := service.Provisioning.AdmitCold(ctx, machine.FreshRequest{
		TenantID: "tenant",
		Key:      "cancel-wait",
		Image:    testfixture.ColdImage,
		Shape:    testfixture.ColdShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ctx.Err() == nil {
		t.Fatal("caller was not canceled after admission")
	}
	if step := testutil.AwaitColdWorker(t, service, operation.ID); step.Status != "succeeded" {
		t.Fatal("caller cancellation canceled accepted work", step.State)
	}
}

func TestHavenProvisionRejectsChangedTemplateRequest(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, backend := testapp.ColdService(t, func(point string) error {
		if point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	})
	accepted, err := service.Provisioning.AdmitCold(t.Context(), machine.FreshRequest{
		TenantID: "tenant",
		Key:      "interrupted",
		Image:    testfixture.ColdImage,
		Shape:    testfixture.ColdShape,
	})
	if !errors.Is(err, errs.ErrInterrupted) || accepted.ID == "" {
		t.Fatalf("expected a committed admission before dispatch, got %v", err)
	}
	// Tamper with the frozen intent document; the equivalent legacy write hit
	// operation_resource_requests before 029 moved requests into operations.request.
	changed := "sha256:" + strings.Repeat("b", 64)
	if _, err := service.State.Database().Exec("UPDATE operations SET request=replace(request,?,?) WHERE id=?", testfixture.ColdImage, changed, accepted.ID); err != nil {
		t.Fatal(err)
	}
	if err := service.Provisioning.Resume(accepted.ID); err == nil || !strings.Contains(err.Error(), "cold request differs from frozen step") {
		t.Fatalf("expected changed image rejection, got %v", err)
	}
	if backend.Count("prepare") != 0 || backend.Count("launch") != 0 {
		t.Fatal("provisioning acted on changed template request")
	}
}

func TestHavenStepMissingSourceAndQuotaRetainState(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, scenario := range []string{
		"quota-boundary",
		"missing-image-owner",
		"missing-tenant",
		"catalog-manifest-mismatch",
	} {
		t.Run(scenario, func(t *testing.T) {
			service, backend := testapp.ColdService(t, nil)
			switch scenario {
			case "quota-boundary":
				_, err := service.State.Database().Exec("UPDATE tenants SET max_storage_mib=63 WHERE id='tenant'")
				if err != nil {
					t.Fatal(err)
				}
			case "missing-image-owner":
				// Simulate damage to the published image catalog. Provisioning
				// must re-read the image authority inside its transaction.
				result, err := service.State.Database().Exec("DELETE FROM images WHERE digest=?", testfixture.ColdImage)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.RequireOne(result.RowsAffected()); err != nil {
					t.Fatal("remove fixture image owner", err)
				}
			case "missing-tenant":
				if _, err := service.State.Database().Exec("DELETE FROM tenants WHERE id='tenant'"); err != nil {
					t.Fatal(err)
				}
			case "catalog-manifest-mismatch":
				manifest, err := image.LoadManifest(context.Background(), service.State.Database(), "sha256:"+strings.Repeat("a", 64))
				if err != nil {
					t.Fatal(err)
				}
				manifest.Tools = map[string]string{
					"unexpected": "fixture",
				}
				if err = fsutil.WriteJSON(filepath.Join(service.State.Directory(), "images", manifest.Digest[7:], "image.json"), manifest); err != nil {
					t.Fatal(err)
				}
			}
			var before int
			if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM operation_steps").Scan(&before); err != nil {
				t.Fatal(err)
			}
			_, err := service.Provisioning.AdmitCold(context.Background(), machine.FreshRequest{
				TenantID: "tenant",
				Key:      "denied",
				Image:    testfixture.ColdImage,
				Shape:    testfixture.ColdShape,
			})
			if err == nil {
				t.Fatal("unproved admission accepted")
			}
			if scenario == "quota-boundary" && !errors.Is(err, errs.ErrExhausted) {
				t.Fatalf("quota boundary returned %v, want ErrExhausted", err)
			}
			var count int
			if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM operation_steps").Scan(&count); err != nil || count != before {
				t.Fatal("denied request created a step", count, err)
			}
			if backend.Count("prepare") != 0 || backend.Count("launch") != 0 {
				t.Fatal("denied request performed effects")
			}
		})
	}
}

func TestHavenInstanceRejectsReplacedPreparedDisk(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, backend := testapp.ColdService(t, func(point string) error {
		if point == "step_agent_ready" {
			return errs.ErrInterrupted
		}
		return nil
	})
	operation := testfixture.ColdClaim(t, service, "disk-proof")
	before := testutil.AwaitColdWorker(t, service, operation.ID)
	if before.State.DiskIdentity == nil {
		t.Fatal("prepared inode was not durably recorded")
	}
	if err := os.Rename(before.Input.Resource.Disk, filepath.Join(t.TempDir(), "original-inode")); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(before.Input.Resource.Disk, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	truncateErr := file.Truncate(before.Input.Resource.Config.Shape.DiskMiB << 20)
	if err = errors.Join(truncateErr, file.Close()); err != nil {
		t.Fatal(err)
	}
	service = testapp.ReopenCloneService(t, service, backend)
	after := testutil.AwaitColdWorker(t, service, operation.ID)
	if after.Status == "succeeded" || after.State.Witness != "" || backend.Count("launch") != 1 {
		t.Fatal("replacement was recertified into a ready generation")
	}
	if *after.State.DiskIdentity != *before.State.DiskIdentity {
		t.Fatal("recovery regenerated the prepared proof")
	}
	coldResponsibility(t, service, operation, false)
}

func TestHavenStepReleaseAtomicRetirement(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, write := range []struct {
		name      string
		event     string
		table     string
		condition string
	}{
		{"quota_vm_disk", "DELETE", "quota_resources", "OLD.kind='vm_disk'"},
		{"vm_generations", "DELETE", "vm_generations", "1"},
		{"vms", "DELETE", "vms", "1"},
		{"deletion_claims", "UPDATE OF claimed", "deletion_claims", "1"},
		{"cleanup_done", "UPDATE", "operation_steps", "NEW.cleanup_status='done'"},
		{"release_succeeded", "UPDATE", "operation_steps", "NEW.action='release' AND NEW.status='succeeded'"},
		{"operation_succeeded", "UPDATE", "operations", "NEW.status='succeeded'"},
	} {
		for _, mode := range []string{
			"ABORT,'fixture retirement rejection'",
			"IGNORE",
		} {
			t.Run(write.name+"/"+strings.Split(mode, ",")[0], func(t *testing.T) {
				service, backend := testapp.ColdService(t, nil)
				claim := testfixture.ColdClaim(t, service, "claim")
				if step := testutil.AwaitColdWorker(t, service, claim.ID); step.Status != "succeeded" {
					t.Fatal(step.State)
				}
				statement := fmt.Sprintf("CREATE TRIGGER reject_retirement BEFORE %s ON %s WHEN %s BEGIN SELECT RAISE(%s); END", write.event, write.table, write.condition, mode)
				if _, err := service.State.Database().Exec(statement); err != nil {
					t.Fatal(err)
				}
				release, err := service.VMReclamation.AdmitRelease(context.Background(), machine.ReleaseRequest{
					TenantID:  "tenant",
					Key:       "release",
					SandboxID: claim.Result.SandboxID,
				})
				if err != nil {
					t.Fatal(err)
				}
				step := testutil.AwaitColdWorker(t, service, release.ID)
				if step.Status != "running" || step.State.Phase != "files_removed" {
					t.Fatalf("failed retirement fixed a terminal result: %+v", step.State)
				}
				if _, err = os.Lstat(step.Input.Resource.Dir); !os.IsNotExist(err) {
					t.Fatal("fixture did not reach actual file removal", err)
				}
				var slots, storage, vm, receipt, cleanup int
				if err = service.State.Database().QueryRow("SELECT (SELECT SUM(sandbox_slots) FROM quota_resources),(SELECT SUM(storage_mib) FROM quota_resources),(SELECT COUNT(*) FROM vms),(SELECT COUNT(*) FROM deletion_claims WHERE claimed=1),(SELECT COUNT(*) FROM operation_steps WHERE cleanup_status='pending')").Scan(&slots, &storage, &vm, &receipt, &cleanup); err != nil || slots != 1 || storage != 64 || vm != 1 || receipt != 1 || cleanup != 1 {
					t.Fatal("partial responsibility retirement", slots, storage, vm, receipt, cleanup, err)
				}
				if _, err = service.State.Database().Exec("DROP TRIGGER reject_retirement"); err != nil {
					t.Fatal(err)
				}
				service = testapp.ReopenCloneService(t, service, backend)
				if step = testutil.AwaitColdWorker(t, service, release.ID); step.Status != "succeeded" {
					t.Fatal("retirement did not resume original proof", step.State)
				}
				if backend.Count("launch") != 1 {
					t.Fatal("retirement replay recreated a VM")
				}
			})
		}
	}
}

func TestHavenStepReleaseRetainsForeignReference(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, backend := testapp.ColdService(t, func(point string) error {
		if point == "release_admitted" {
			return errs.ErrInterrupted
		}
		return nil
	})
	claim := testfixture.ColdClaim(t, service, "claim")
	if step := testutil.AwaitColdWorker(t, service, claim.ID); step.Status != "succeeded" {
		t.Fatal(step.State)
	}
	release, err := service.VMReclamation.AdmitRelease(context.Background(), machine.ReleaseRequest{
		TenantID:  "tenant",
		Key:       "release",
		SandboxID: claim.Result.SandboxID,
	})
	if !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal(err)
	}
	// A second sandbox that still claims the VM is a foreign reader the release
	// never handed over.
	if _, err = service.State.Database().Exec(`INSERT INTO sandboxes(id,tenant,state,image,vcpus,memory_mib,disk_mib,creation_epoch,created_at,provision_source,last_error,operation_id,vm_id,instance,snapshot_id,source_operation_id,slot_operation_id,slot_input_hash,token_digest,settings,settings_generation,fence_operation_id)
SELECT 'foreign-reader',tenant,'running',image,vcpus,memory_mib,disk_mib,creation_epoch,created_at,provision_source,last_error,NULL,vm_id,instance,snapshot_id,NULL,NULL,NULL,'',NULL,NULL,NULL FROM sandboxes WHERE vm_id=?`, claim.Result.VMID); err != nil {
		t.Fatal(err)
	}
	service = testapp.ReopenCloneService(t, service, backend)
	step := testutil.AwaitColdWorker(t, service, release.ID)
	if step.Status == "succeeded" || backend.Count("stop") != 0 || backend.Count("remove") != 0 {
		t.Fatal("foreign reference did not fence host deletion")
	}
	var storage int64
	if err = service.State.Database().QueryRow("SELECT SUM(storage_mib) FROM quota_resources").Scan(&storage); err != nil || storage != 64 {
		t.Fatal("foreign use released its responsibility", storage, err)
	}
}

func TestHavenStepShutdownKeepsWriterUntilWorkersExit(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, backend := testapp.ColdService(t, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	backend.Before = func(name string, _ loomtypes.Resource) error {
		if name == "prepare" {
			once.Do(func() {
				close(entered)
			})
			<-release
		}
		return nil
	}
	operation := testfixture.ColdClaim(t, service, "shutdown")
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := service.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("close did not respect deadline", err)
	}
	if other, err := testapp.OpenStore(service.State.Directory(), false); !errors.Is(err, store.ErrConflict) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatal("writer was released while an effect was still running", err)
	}
	close(release)
	if err := service.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	opts := service.Options
	opts.Initialize = false
	backend.Before = nil
	resumed, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = resumed.Close(context.Background())
	})
	if step := testutil.AwaitColdWorker(t, resumed, operation.ID); step.Status != "succeeded" {
		t.Fatal("shutdown invented an unexecuted terminal failure", step.State)
	}
}
