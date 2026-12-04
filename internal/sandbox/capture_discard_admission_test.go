package sandbox_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestHavenCaptureDiscardAdmissionAtomicity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, write := range []struct {
		event     string
		table     string
		condition string
	}{
		{"INSERT", "operations", "1"},
		{"INSERT", "operation_steps", "NEW.action='capture_discard'"},
		{"UPDATE", "snapshots", "NEW.deleting=1"},
		{"UPDATE OF cleanup_status", "operation_steps", "NEW.cleanup_status='transferred'"},
		{"UPDATE", "vms", "NEW.operation_id IS NOT NULL"},
	} {
		for _, mode := range []string{
			"ABORT,'fixture capture admission rejection'",
			"IGNORE",
		} {
			t.Run(write.table+mode, func(t *testing.T) {
				service, _, request, failed := failedCaptureFixture(t, false)
				statement := fmt.Sprintf("CREATE TRIGGER deny_capture_discard BEFORE %s ON %s WHEN %s BEGIN SELECT RAISE(%s); END", write.event, write.table, write.condition, mode)
				if _, err := service.State.Database().Exec(statement); err != nil {
					t.Fatal(err)
				}
				if _, err := service.CaptureDiscard.AdmitCaptureDiscard(context.Background(), request); err == nil {
					t.Fatal("capture discard admission denial ignored")
				}
				captureDiscardLiability(t, service, failed, 192)
				var operations, deleting int
				if err := service.State.Database().QueryRow("SELECT (SELECT COUNT(*) FROM operations WHERE idem_key=?),(SELECT deleting FROM snapshots WHERE id=?)", request.Key, failed.Input.Snapshot.ID).Scan(&operations, &deleting); err != nil || operations != 0 || deleting != 0 {
					t.Fatal("admission partially committed", operations, deleting, err)
				}
				current, err := machine.LoadCapture(context.Background(), service.State.Database(), failed.OperationID)
				if err != nil || !reflect.DeepEqual(current, failed) {
					t.Fatal("rejected cleanup changed failed capture", err)
				}
			})
		}
	}
}

func TestHavenCaptureDiscardAuthorization(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, kind := range []string{
		"tenant",
		"instance",
		"stop",
		"not_capture",
		"extra_fee_holder",
		"snapshot_reader",
	} {
		t.Run(kind, func(t *testing.T) {
			service, backend, request, failed := failedCaptureFixture(t, false)
			switch kind {
			case "tenant":
				request.TenantID = "another-tenant"
			case "instance":
				request.ExpectedInstance = workflow.NewID("run-")
			case "stop":
				request.StopOperationID = failed.OperationID
			case "not_capture":
				request.FailedOperationID = failed.Input.Source.OperationID
			case "extra_fee_holder":
				// A second admitted capture_discard step naming the same snapshot
				// is a real second claimant of the frozen capture budget.
				foreign := "capture-discard-foreign"
				if _, err := service.State.Database().Exec("INSERT INTO operations(id,scope_kind,scope_id,idem_key,action,request_kind,status,created_at,finished_at) VALUES(?,?,'tenant',?,'capture_discard','resource','pending','fixture','')", foreign, request.TenantID, foreign); err != nil {
					t.Fatal(err)
				}
				if _, err := service.State.Database().Exec("INSERT INTO operation_steps(operation_id,step_key,action,input_hash,candidate_resource_id,expected_instance,status,cleanup_id,cleanup_resource_kind,cleanup_resource_id,cleanup_status,cleanup_witness_hash) VALUES(?,'capture_discard','capture_discard','fixture',?,'','pending',?, 'snapshot',?,'pending','fixture')", foreign, failed.Input.Snapshot.ID, "capture_discard:"+foreign, failed.Input.Snapshot.ID); err != nil {
					t.Fatal(err)
				}
			case "snapshot_reader":
				// A foreign source lease keeps the snapshot reachable, so the
				// capture discard proof cannot reclaim its bytes.
				if _, err := service.State.Database().Exec("INSERT INTO snapshot_source_leases(snapshot_id,operation_id,step_key) VALUES(?,?,'capture')", failed.Input.Snapshot.ID, failed.OperationID); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := service.CaptureDiscard.AdmitCaptureDiscard(context.Background(), request); err == nil {
				t.Fatal("unscoped or shared capture cleanup accepted")
			}
			captureDiscardLiability(t, service, failed, 192)
			if backend.Count("launch") != 1 {
				t.Fatal("rejected cleanup launched source")
			}
		})
	}
}
