package sandbox_test

import (
	"errors"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestHavenForkCapturedForecastRejectsPersistedBranchLink(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx := t.Context()
	faults := &testfixture.SnapshotFaults{}
	app, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: app,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	faults.Set(func(point string) error {
		if point == "fork_allocation_before_commit" {
			return errs.ErrInterrupted
		}
		return nil
	})
	parent, err := app.CommandAdmission.Execute(ctx, principal, "fork", workflow.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     2,
	})
	if !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal("expected allocation rollback", err)
	}
	db := app.State.Database()
	step, err := sandbox.LoadFork(ctx, db, parent.ID)
	if err != nil || step.State.Phase != "captured" || step.Status != "running" || step.State.Batch != nil {
		t.Fatal("expected captured source with both targets still prefunded", step.State, err)
	}
	before, err := store.HostUsage(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	// A captured row cannot have any committed branch link, even if its
	// progress still records zero. The complete link header is copied intact.
	_, err = db.ExecContext(ctx, `INSERT INTO operation_steps(operation_id, step_key, action, input_hash, candidate_resource_id, expected_instance, status, child_operation_id, child_kind)
		SELECT operation_id,'link:branch:0',action,input_hash,candidate_resource_id,expected_instance,status,child_operation_id,child_kind
		FROM operation_steps WHERE operation_id=? AND step_key='link:capture'`, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	launches := runtime.Count("launch")
	faults.Set(nil)
	if handled, err := app.Forks.Resume(parent.ID); !handled || !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("captured fork with a committed partial batch: handled=%v err=%v", handled, err)
	}
	if after, err := store.HostUsage(ctx, db); err != nil || before != after || runtime.Count("launch") != launches {
		t.Fatalf("partial batch changed forecast or dispatched a clone: before=%+v after=%+v err=%v", before, after, err)
	}
}
