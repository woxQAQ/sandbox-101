package workflows_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestPendingForkRetirementCanFinishWithMissingBranchLink(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	faults := &testfixture.SnapshotFaults{}
	service, runtime, manager := directFixtureWithFault(t, faults.Check)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	faults.Set(func(point string) error {
		if point == "activation_network_on" {
			return errs.ErrUnknown
		}
		return nil
	})
	parent, err := service.CommandAdmission.Execute(ctx, principal, "direct-branch", workflow.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     1,
		Policy: egress.Policy{
			Mode: "direct",
			AllowedCIDRs: []string{
				"8.8.8.8/32",
			},
		},
	})
	if !errors.Is(err, errs.ErrUnknown) {
		t.Fatal("expected an undelivered branch with its original policy", err)
	}
	db := service.State.Database()
	group, err := sandbox.LoadFork(ctx, db, parent.ID)
	if err != nil || group.State.Batch == nil || len(group.State.Batch.Branches) != 1 {
		t.Fatal("expected the original branch", err)
	}
	branch := group.State.Batch.Branches[0]
	manager.CleanupMu.Lock()
	cleanup := manager.Cleanups[branch.Target.ID]
	manager.CleanupMu.Unlock()
	if cleanup == nil {
		t.Fatal("branch did not bind its direct retirement")
	}
	runtime.PolicyMu.Lock()
	runtime.RejectClear = true
	runtime.PolicyMu.Unlock()
	if err := cleanup(); err == nil {
		t.Fatal("expected interrupted policy retirement")
	}
	retirement, err := machine.LoadDirectRetirement(ctx, db, branch.Child.ID)
	if err != nil || retirement.State.Phase != "pending" {
		t.Fatal("missing pending retirement", err)
	}
	if err := testutil.RequireWrite(db.ExecContext(ctx, `DELETE FROM operation_steps WHERE operation_id=? AND step_key='link:branch:0'`, parent.ID)); err != nil {
		t.Fatal(err)
	}
	runtime.PolicyMu.Lock()
	runtime.RejectClear = false
	runtime.PolicyMu.Unlock()
	faults.Set(nil)
	if err := service.Reconcile.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	testutil.WaitFixtureWorker(t, service, branch.Child.ID)
	retirement, err = machine.LoadDirectRetirement(ctx, db, branch.Child.ID)
	if err != nil || retirement.Status != "succeeded" {
		t.Fatal("independent policy retirement did not finish", retirement.Status, err)
	}
	state, err := service.OperationMonitor.GetForTenant(ctx, principal.TenantID, branch.Child.ID)
	if err != nil || workflow.IsTerminal(state.Status) {
		t.Fatal("retirement advanced the undelivered branch", state, err)
	}
}

func TestPendingForkBranchesRequireTheirBatchOnRecovery(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, func(point string) error {
		if point == "fork_allocated" {
			return errs.ErrInterrupted
		}
		return nil
	}, testfixture.RestorableBackend)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	parent, err := service.CommandAdmission.Execute(ctx, principal, "batch", workflow.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     2,
	})
	if !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal("fork did not stop at committed allocation", err)
	}
	db := service.State.Database()
	group, err := sandbox.LoadFork(ctx, db, parent.ID)
	if err != nil || group.State.Batch == nil || len(group.State.Batch.Branches) != 2 {
		t.Fatal("expected two original branches", err)
	}
	for _, branch := range group.State.Batch.Branches {
		if err := service.Provisioning.Resume(branch.Child.ID); !errors.Is(err, errs.ErrInterrupted) {
			t.Fatalf("independent resume of %s returned %v", branch.Role, err)
		}
	}
	t.Run("linked clone with changed command", func(t *testing.T) {
		id := group.State.Batch.Branches[0].Child.ID
		var request []byte
		if err := db.QueryRowContext(ctx, `SELECT request FROM operations WHERE id=?`, id).Scan(&request); err != nil {
			t.Fatal(err)
		}
		if err := testutil.RequireWrite(db.ExecContext(ctx, `UPDATE operations SET request=json_set(request,'$.command.action','claim') WHERE id=?`, id)); err != nil {
			t.Fatal(err)
		}
		if err := service.Reconcile.Dispatch(id); !errors.Is(err, errs.ErrManualRecovery) {
			t.Fatalf("changed branch command reached independent dispatch: %v", err)
		}
		if worker := service.Workers.State(id); worker.Completed || worker.Active {
			t.Fatalf("changed branch acquired a worker: %+v", worker)
		}
		if err := testutil.RequireWrite(db.ExecContext(ctx, `UPDATE operations SET request=? WHERE id=?`, request, id)); err != nil {
			t.Fatal(err)
		}
	})
	// The intact first link cannot authorize its branch while its sibling is missing.
	removed, err := db.ExecContext(ctx, `DELETE FROM operation_steps WHERE operation_id=? AND step_key='link:branch:1'`, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := removed.RowsAffected(); n != 1 || err != nil {
		t.Fatalf("removed %d links: %v", n, err)
	}
	if err := service.Reconcile.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := service.OperationMonitor.Wait(ctx, principal, parent.ID); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatal("periodic recovery did not report the broken group", err)
	}
	for _, branch := range group.State.Batch.Branches {
		id := branch.Child.ID
		if err := service.Reconcile.Dispatch(id); err != nil {
			t.Fatal(err)
		}
		if worker := service.Workers.State(id); worker.Active || worker.Completed {
			t.Fatalf("ordinary recovery took custody of %s: %+v", branch.Role, worker)
		}
		state, err := service.OperationMonitor.GetForTenant(ctx, principal.TenantID, id)
		if err != nil || state.Status != "pending" {
			t.Fatalf("ordinary recovery advanced %s: %+v, %v", branch.Role, state, err)
		}
	}
	// Remove the group root as well. Startup can now discover the damage only
	// from the admitted branch side, before opening the store for effects.
	// The snapshot lease references the root through a foreign key.
	if _, err := db.ExecContext(ctx, `DELETE FROM snapshot_source_leases WHERE operation_id=? AND step_key='fork_group'`, parent.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM operation_steps WHERE operation_id=? AND step_key='fork_group'`, parent.ID); err != nil {
		t.Fatal(err)
	}
	opts := service.Options
	opts.Initialize = false
	if err := service.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := application.Open(opts)
	if reopened != nil {
		_ = reopened.Close(ctx)
		t.Fatal("startup accepted branches without their group")
	}
	if err == nil || !strings.Contains(err.Error(), "lacks its allocated parent link") {
		t.Fatal("startup did not diagnose the orphaned fork", err)
	}
	if calls := runtime.Count("clone"); calls != 0 {
		t.Fatalf("recovery dispatched %d clone effects", calls)
	}
}
