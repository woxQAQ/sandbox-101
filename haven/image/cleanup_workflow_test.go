package image_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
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
			collector, err := service.Images.AdmitCleanup(ctx, authorization.Principal{
				Root:     true,
				TenantID: "root",
			}, "cleanup", image.ImageCleanupRequest{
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
			if _, err = service.OperationMonitor.WaitManagement(ctx, authorization.Principal{
				Root:     true,
				TenantID: "root",
			}, collector.ID); err != nil {
				t.Fatal(err)
			}
			if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM images WHERE manifest IS NULL AND host_bytes>0").Scan(&intents); err != nil || intents != 0 {
				t.Fatal("collected import intent kept its unlanded bound", intents, err)
			}
			unchanged, err := service.OperationMonitor.GetManagementOperation(ctx, authorization.Principal{
				Root: true,
			}, original.ID)
			if err != nil || !reflect.DeepEqual(unchanged, original) {
				t.Fatal("work cleanup changed failed import", unchanged, original, err)
			}
		})
	}
}
