package workflows_test

import (
	"context"
	"testing"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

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
