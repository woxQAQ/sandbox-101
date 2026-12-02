package machine_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/machine"
)

func TestRestoreRechecksCaptureFilesBeforeCreatingBacking(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, backend, source := testapp.CloneFixtureWithFault(t, faults.Check)
	faults.Set(func(point string) error {
		if point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	})
	clone := testfixture.AdmitCloneFixture(t, service, source.Result.SnapshotID, "clone")
	accepted, err := machine.LoadResourceStep(t.Context(), service.State.Database(), clone.ID)
	if err != nil {
		t.Fatal(err)
	}
	// The capture and its lease still exist, but the payload no longer matches
	// the digest frozen at admission. Recovery must retain the source lease.
	state := filepath.Join(accepted.Input.Restore.Snapshot.Dir, "ch", "state.json")
	if err := os.Chmod(state, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(state, []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	service = testapp.ReopenCloneService(t, service, backend)
	failed := testutil.AwaitColdWorker(t, service, clone.ID)
	if failed.Status != "failed" || !failed.State.RestoreBlocked || failed.State.Materials != nil || failed.State.BackingReady || backend.Count("launch") != 1 {
		t.Fatal("restore accepted changed capture files", failed.State)
	}
	var leases int
	err = service.State.Database().QueryRowContext(t.Context(), `SELECT count(*) FROM snapshot_source_leases
		WHERE snapshot_id=? AND operation_id=? AND step_key='resource' AND deleted_at IS NULL`, source.Result.SnapshotID, clone.ID).Scan(&leases)
	if err != nil || leases != 1 {
		t.Fatal("damaged capture lost its restore lease", leases, err)
	}
}
