package sandbox_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestHavenCaptureConflictDoesNotDispatch(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	faults.Set(func(point string) error {
		if point == "capture_admitted" {
			return errs.ErrInterrupted
		}
		return nil
	})
	service, backend := testapp.ColdService(t, faults.Check)
	accepted, request := testfixture.CaptureReady(t, service, "capture")
	original, err := machine.LoadCapture(context.Background(), service.State.Database(), accepted.ID)
	if err != nil {
		t.Fatal(err)
	}
	faults.Set(nil)
	conflicting := request
	conflicting.ExpectedInstance = workflow.NewID("run-")
	_, err = service.Captures.AdmitCapture(context.Background(), conflicting)
	worker := service.Workers.State(accepted.ID)
	if !errors.Is(err, errs.ErrConflict) || worker.Active || worker.Completed || backend.Count("pause") != 0 || backend.Count("capture") != 0 {
		t.Fatal("conflicting capture request dispatched retained work", worker, err)
	}
	var storage int
	if err = service.State.Database().QueryRow("SELECT SUM(storage_mib) FROM quota_resources").Scan(&storage); err != nil || storage != 256 {
		t.Fatal("conflicting request changed frozen responsibility", storage, err)
	}
	replay, err := service.Captures.AdmitCapture(context.Background(), request)
	if err != nil || replay.ID != accepted.ID {
		t.Fatal("matching capture replay changed operation", replay, err)
	}
	done := testutil.AwaitCapture(t, service, accepted.ID)
	if done.Status != "succeeded" || done.Hash != original.Hash || !reflect.DeepEqual(done.Input, original.Input) || backend.Count("capture") != 1 {
		t.Fatal("matching replay did not use original capture proof", done)
	}
	testutil.CapturePublished(t, service, done, true)
}

func TestHavenCaptureAdmissionRejectsExhaustedQuotaAndIgnoredOwner(t *testing.T) {
	testutil.ParallelLifecycle(t)
	t.Run("peak-quota-before-pause", func(t *testing.T) {
		service, backend := testapp.ColdService(t, nil)
		claim := testfixture.ColdClaim(t, service, "source")
		source := testutil.AwaitColdWorker(t, service, claim.ID)
		if _, err := service.State.Database().Exec("UPDATE tenants SET max_storage_mib=255 WHERE id='tenant'"); err != nil {
			t.Fatal(err)
		}
		if _, err := service.Captures.AdmitCapture(context.Background(), machine.CaptureRequest{
			TenantID:         "tenant",
			Key:              "exhausted",
			SandboxID:        claim.Result.SandboxID,
			ExpectedInstance: source.State.Witness,
		}); !errors.Is(err, errs.ErrExhausted) {
			t.Fatalf("quota-exhausted capture returned %v, want ErrExhausted", err)
		}
		var ops, steps, snapshots, storage int
		if err := service.State.Database().QueryRow(
			"SELECT (SELECT COUNT(*) FROM operations WHERE idem_key='exhausted'),(SELECT COUNT(*) FROM operation_steps WHERE step_key='capture'),(SELECT COUNT(*) FROM snapshots),(SELECT SUM(storage_mib) FROM quota_resources)",
		).Scan(&ops, &steps, &snapshots, &storage); err != nil || ops != 0 || steps != 0 || snapshots != 0 || storage != 64 {
			t.Fatal("quota-rejected capture left durable state behind", ops, steps, snapshots, storage, err)
		}
		if backend.Count("pause") != 0 {
			t.Fatal("quota refusal happened after pause")
		}
	})
	t.Run("admission-ignore", func(t *testing.T) {
		service, backend := testapp.ColdService(t, nil)
		claim := testfixture.ColdClaim(t, service, "source")
		source := testutil.AwaitColdWorker(t, service, claim.ID)
		if _, err := service.State.Database().Exec("CREATE TRIGGER deny_capture_owner BEFORE INSERT ON snapshots BEGIN SELECT RAISE(IGNORE); END"); err != nil {
			t.Fatal(err)
		}
		if _, err := service.Captures.AdmitCapture(context.Background(), machine.CaptureRequest{
			TenantID:         "tenant",
			Key:              "deny",
			SandboxID:        claim.Result.SandboxID,
			ExpectedInstance: source.State.Witness,
		}); err == nil {
			t.Fatal("ignored owner registration was accepted")
		}
		var ops, steps, snapshots, storage int
		if err := service.State.Database().QueryRow(
			"SELECT (SELECT COUNT(*) FROM operations WHERE idem_key='deny'),(SELECT COUNT(*) FROM operation_steps WHERE step_key='capture'),(SELECT COUNT(*) FROM snapshots),(SELECT SUM(storage_mib) FROM quota_resources)",
		).Scan(&ops, &steps, &snapshots, &storage); err != nil || ops != 0 || steps != 0 || snapshots != 0 || storage != 64 {
			t.Fatal("partial capture admission", ops, steps, snapshots, storage, err)
		}
		if backend.Count("pause") != 0 {
			t.Fatal("uncommitted capture paused source")
		}
	})
}
