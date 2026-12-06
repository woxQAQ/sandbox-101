package image_test

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
)

func TestHavenActualOCIWorkCleanupRecovery(t *testing.T) {
	for _, boundary := range []string{
		"image_cleanup_prepared",
		"image_cleanup_file_removed",
		"image_cleanup_completion_before_commit",
	} {
		t.Run(boundary, func(t *testing.T) {
			service, original := testapp.FailedCachedImport(t, func(point string) error {
				if point == boundary {
					return errs.ErrInterrupted
				}
				return nil
			})
			backend := service.Options.Backend
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			collector, err := service.Images.AdmitCleanup(ctx, auth.Principal{
				Root:     true,
				TenantID: "root",
			}, "cleanup", image.CleanupRequest{
				ImportOperationID: original.ID,
			})
			if err != nil {
				t.Fatal(err)
			}
			testutil.WaitImportInterruption(t, service, collector.ID)
			var intents int
			if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM images WHERE manifest IS NULL AND host_bytes>0").Scan(&intents); err != nil || intents != 1 {
				t.Fatal("unconfirmed collection retired the unlanded import bound", intents, err)
			}
			service = testapp.ReopenCloneService(t, service, backend)
			if _, err = service.OperationMonitor.WaitManagement(ctx, auth.Principal{
				Root:     true,
				TenantID: "root",
			}, collector.ID); err != nil {
				t.Fatal(err)
			}
			if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM images WHERE manifest IS NULL AND host_bytes>0").Scan(&intents); err != nil || intents != 0 {
				t.Fatal("collected import intent kept its unlanded bound", intents, err)
			}
			unchanged, err := service.OperationMonitor.GetManagementOperation(ctx, auth.Principal{
				Root: true,
			}, original.ID)
			if err != nil || !reflect.DeepEqual(unchanged, original) {
				t.Fatal("work cleanup changed failed import", unchanged, original, err)
			}
		})
	}
}

func TestHavenImageCleanupRetainsResponsibilityUntilAtomicCompletion(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, condition := range []string{
		"ignored_step",
		"changed_host_reservation",
	} {
		t.Run(condition, func(t *testing.T) {
			service, id, options := pendingImageRecovery(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			root := auth.Principal{
				Root:     true,
				TenantID: "root",
			}
			if err := service.Reconcile.Dispatch(id); err != nil {
				t.Fatal(err)
			}
			original, err := service.OperationMonitor.WaitManagement(ctx, root, id)
			if err == nil || original.Status != "failed" {
				t.Fatal(original, err)
			}
			expectedStorageBytes := int64(64 << 20)
			if condition == "ignored_step" {
				_, err = service.State.Database().Exec(`CREATE TRIGGER ignore_image_completion BEFORE UPDATE ON operation_steps
					WHEN OLD.step_key='image_cleanup' AND NEW.status='succeeded'
					BEGIN SELECT RAISE(IGNORE); END`)
			} else {
				expectedStorageBytes++
				_, err = service.State.Database().Exec("UPDATE images SET host_bytes=host_bytes+1 WHERE manifest IS NULL AND operation_id=?", id)
			}
			if err != nil {
				t.Fatal(err)
			}
			collector, err := service.Images.AdmitCleanup(ctx, root, "cleanup", image.CleanupRequest{
				ImportOperationID: id,
			})
			if err != nil {
				t.Fatal(err)
			}
			retained, err := service.OperationMonitor.WaitManagement(ctx, root, collector.ID)
			if err == nil || retained.Status != "pending" || ctx.Err() != nil {
				t.Fatal("completion did not retain unfinished responsibility", retained, err)
			}
			if _, err = os.Stat(filepath.Join(service.State.Directory(), "imports", id)); !os.IsNotExist(err) {
				t.Fatal("fixture did not reach physical deletion before metadata rejection", err)
			}
			var stepStatus, phase string
			if err = service.State.Database().QueryRow("SELECT status,phase FROM operation_steps WHERE operation_id=? AND step_key='image_cleanup'", collector.ID).Scan(&stepStatus, &phase); err != nil || stepStatus != "running" || phase != "removed" {
				t.Fatal("collector did not retain the physical deletion proof", stepStatus, phase, err)
			}
			var storageBytes int64
			var intents, pending int
			if err = service.State.Database().QueryRow(`SELECT
				(SELECT host_bytes FROM images WHERE manifest IS NULL AND operation_id=?),
				(SELECT COUNT(*) FROM images WHERE manifest IS NULL AND operation_id=?),
				(SELECT COUNT(*) FROM operation_steps WHERE cleanup_id IN (?,?) AND cleanup_status='pending')`,
				id, id, "image_import:"+id, "image_cleanup:"+collector.ID,
			).Scan(&storageBytes, &intents, &pending); err != nil || storageBytes != expectedStorageBytes || intents != 1 || pending != 2 {
				t.Fatal("failed handoff partially retired responsibility", storageBytes, intents, pending, err)
			}
			if condition == "ignored_step" {
				_, err = service.State.Database().Exec("DROP TRIGGER ignore_image_completion")
			} else {
				_, err = service.State.Database().Exec("UPDATE images SET host_bytes=host_bytes-1 WHERE manifest IS NULL AND operation_id=?", id)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = service.Reconcile.ResumePending(); err != nil {
				t.Fatal(err)
			}
			if _, err = service.OperationMonitor.WaitManagement(ctx, root, collector.ID); err != nil {
				t.Fatal(err)
			}
			var remaining int
			if err = service.State.Database().QueryRow(`SELECT
				(SELECT COUNT(*) FROM images WHERE digest=? AND manifest IS NULL)+
				(SELECT COUNT(*) FROM operation_steps WHERE cleanup_id IN (?,?) AND cleanup_status='pending')`,
				options.Digest, "image_import:"+id, "image_cleanup:"+collector.ID,
			).Scan(&remaining); err != nil || remaining != 0 {
				t.Fatal("confirmed cleanup retained discharged responsibility", remaining, err)
			}
			unchanged, err := service.OperationMonitor.GetManagementOperation(ctx, root, id)
			if err != nil || !reflect.DeepEqual(original, unchanged) {
				t.Fatal("collector rewrote the original import outcome", unchanged, err)
			}
		})
	}
}

// This private recovery fixture starts with a frozen plan whose source vanished
// before staging. The real runner prepares owned directories and records failure;
// no EROFS materialization, namespace or VM behavior is represented by this fixture.
func pendingImageRecovery(t *testing.T) (*application.App, string, erofs.ImageImportOptions) {
	t.Helper()
	service, _ := testapp.ColdService(t, nil)
	id, options := testfixture.SeedPendingImageImport(t, service.State)
	return service, id, options
}
