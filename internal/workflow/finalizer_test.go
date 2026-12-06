package workflow_test

import (
	"context"
	"database/sql"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestFinalizerApplyProjectsAfterAllTransitions(t *testing.T) {
	ctx := t.Context()
	db := testfixture.OpenState(t).Database()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	initial := workflow.Result{
		SnapshotID: "original",
	}
	replaced := workflow.Result{
		SnapshotID: "replacement",
	}
	failed := workflow.Result{
		Error: "deletion failed",
	}
	for _, id := range []string{
		"failed",
		"kept",
		"replaced",
	} {
		recordFinalizerAdmission(t, tx, id, initial)
		if err := workflow.NewRepositoryInTx(tx).MarkRunning(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	want := []workflow.State{
		{
			ID:     "replaced",
			Status: "succeeded",
			Result: replaced,
		},
		{
			ID:     "kept",
			Status: "succeeded",
			Result: initial,
		},
		{
			ID:     "failed",
			Status: "failed",
			Result: failed,
		},
	}
	var projected []string
	finalizer := workflow.NewFinalizer(func(ctx context.Context, readTx *sql.Tx, id string) (types.Operation, error) {
		if len(projected) == 0 {
			repo := workflow.NewRepositoryInTx(readTx)
			for _, state := range want {
				status, result, err := repo.StatusAndResult(ctx, state.ID)
				if err != nil {
					t.Fatal(err)
				}
				if status != state.Status || !reflect.DeepEqual(result, state.Result) {
					t.Fatalf("first projection sees %s as (%s, %+v), want (%s, %+v)", state.ID, status, result, state.Status, state.Result)
				}
			}
		}
		projected = append(projected, id)
		view, _, err := workflow.ProjectionHeader(ctx, readTx, id)
		return view, err
	})
	if err := finalizer.Apply(ctx, tx,
		workflow.SucceedWithResult("replaced", replaced),
		workflow.Succeed("kept"),
		workflow.Fail("failed", failed),
	); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(projected, []string{
		"replaced",
		"kept",
		"failed",
	}) {
		t.Fatalf("projection order = %v, want [replaced kept failed]", projected)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, state := range want {
		view, err := workflow.LoadTerminalView(ctx, db, state.ID)
		if err != nil {
			t.Fatal(err)
		}
		if view.ID != state.ID || view.Status != state.Status || view.SnapshotID != state.Result.SnapshotID {
			t.Fatalf("frozen view for %s has ID %q, status %q, snapshot %q", state.ID, view.ID, view.Status, view.SnapshotID)
		}
	}
}

func TestFinalizerCompletesAdmissionInSameTransaction(t *testing.T) {
	db := testfixture.OpenState(t).Database()
	initial := workflow.Result{
		SnapshotID: "original",
	}
	failed := workflow.Result{
		SnapshotID: "partial",
		Error:      "deletion failed",
	}
	for _, tc := range []struct {
		status     string
		transition workflow.Transition
		result     workflow.Result
	}{
		{"succeeded", workflow.Succeed("succeeded"), initial},
		{"failed", workflow.Fail("failed", failed), failed},
	} {
		t.Run(tc.status, func(t *testing.T) {
			ctx := t.Context()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			admission := recordFinalizerAdmission(t, tx, tc.status, initial)
			view, _, err := workflow.ProjectionHeader(ctx, tx, admission.ID)
			if err != nil {
				t.Fatal(err)
			}
			if view.Status != workflow.StatusPending || !view.FinishedAt.IsZero() {
				t.Fatalf("new admission has status %q, finished at %v", view.Status, view.FinishedAt)
			}
			finalizer := workflow.NewFinalizer(sandbox.ProjectOperation)
			if err := finalizer.Apply(ctx, tx, tc.transition); err != nil {
				t.Fatal(err)
			}
			frozen, err := workflow.LoadTerminalViewInTx(ctx, tx, admission.ID)
			if err != nil {
				t.Fatal(err)
			}
			if frozen.Status != tc.status || frozen.SnapshotID != tc.result.SnapshotID || frozen.FinishedAt.IsZero() {
				t.Fatalf("terminal delivery has status %q, snapshot %q, finished at %v", frozen.Status, frozen.SnapshotID, frozen.FinishedAt)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}

			retry, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer retry.Rollback()
			replayed := workflow.NewFinalizer(func(ctx context.Context, tx *sql.Tx, id string) (types.Operation, error) {
				t.Errorf("terminal transition projected %s again", id)
				return sandbox.ProjectOperation(ctx, tx, id)
			})
			if err := replayed.Apply(ctx, retry, tc.transition); err == nil {
				t.Fatal("terminal transition accepted a replay")
			}
			if err := retry.Rollback(); err != nil {
				t.Fatal(err)
			}
			scope := workflow.Scope{
				Kind: admission.ScopeKind,
				ID:   admission.ScopeID,
			}
			state, found, err := workflow.NewRepository(db).FindByIdempotencyKey(ctx, scope, admission.Key, admission.Request)
			if err != nil || !found || state.ID != admission.ID || state.Status != tc.status || !reflect.DeepEqual(state.Result, tc.result) {
				t.Fatalf("idempotent lookup returned %+v, found=%t, err=%v", state, found, err)
			}
			delivered, err := workflow.LoadTerminalView(ctx, db, state.ID)
			if err != nil || !reflect.DeepEqual(delivered, frozen) {
				t.Fatalf("delivery after replay = %+v, err=%v, want %+v", delivered, err, frozen)
			}
		})
	}
}

func TestFinalizerProjectsFrozenCommandAndCheckpointDeleteSpelling(t *testing.T) {
	ctx := t.Context()
	db := testfixture.OpenState(t).Database()
	submitted := types.Command{
		Action:       "claim",
		SandboxID:    "sbx-1",
		CheckpointID: "ckpt-1",
		Image:        "sha256:1",
		Shape: types.Shape{
			VCPUs:     2,
			MemoryMiB: 512,
			DiskMiB:   1024,
		},
		SnapshotID:    "snap-1",
		Warmup:        "true",
		TTLSeconds:    300,
		OnExpire:      "pause",
		AutoRenew:     true,
		LeaseDeadline: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		Env: map[string]string{
			"PLAIN": "visible",
		},
		Policy: types.Policy{
			Mode: "proxy",
			AllowedHosts: []string{
				"api.example",
			},
			AllowedCIDRs: []string{
				"10.0.0.0/8",
			},
			MaxConnections: 8,
		},
		Count:              2,
		CredentialsVersion: "cred-1",
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	repo := workflow.NewRepositoryInTx(tx)
	for _, tc := range []struct {
		id     string
		intent workflow.Intent
		result workflow.Result
	}{
		{
			id:     "op-full",
			intent: workflow.NewIntent(submitted),
			result: workflow.Result{
				SandboxID: "sbx-1",
			},
		},
		{
			id: "op-ckpt-del",
			intent: workflow.Intent{
				Action:       "checkpoint_delete",
				CheckpointID: "ckpt-1",
			},
			result: workflow.Result{
				CheckpointID: "ckpt-1",
			},
		},
	} {
		if err := repo.RecordAdmission(ctx, workflow.Admission{
			ID:         tc.id,
			Key:        tc.id,
			ScopeKind:  workflow.ScopeTenant,
			ScopeID:    "tenant",
			CallerRole: "tenant",
			Request:    workflow.CommandRequest(tc.intent),
			Result:     tc.result,
		}); err != nil {
			t.Fatal(err)
		}
		if err := repo.MarkRunning(ctx, tc.id); err != nil {
			t.Fatal(err)
		}
	}
	finalizer := workflow.NewFinalizer(func(ctx context.Context, readTx *sql.Tx, id string) (types.Operation, error) {
		view, _, err := workflow.ProjectionHeader(ctx, readTx, id)
		if err != nil {
			return view, err
		}
		if id == "op-full" {
			view.Result.Sandbox = &types.Sandbox{
				ID:    "sbx-1",
				State: "running",
			}
		}
		return view, nil
	})
	if err := finalizer.Apply(ctx, tx, workflow.Succeed("op-full"), workflow.Succeed("op-ckpt-del")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	fullView, err := workflow.LoadTerminalView(ctx, db, "op-full")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fullView.Command, submitted) {
		t.Fatalf("projected command %+v differs from submitted %+v", fullView.Command, submitted)
	}
	delView, err := workflow.LoadTerminalView(ctx, db, "op-ckpt-del")
	if err != nil {
		t.Fatal(err)
	}
	if delView.Command.Action != "delete_checkpoint" || delView.Command.CheckpointID != "ckpt-1" {
		t.Fatalf("checkpoint deletion projected as %+v", delView.Command)
	}
}

func recordFinalizerAdmission(t *testing.T, tx *sql.Tx, id string, result workflow.Result) workflow.Admission {
	t.Helper()
	admission := workflow.Admission{
		ID:         id,
		Key:        id,
		ScopeKind:  workflow.ScopeTenant,
		ScopeID:    "tenant",
		CallerRole: "tenant",
		Request: workflow.CommandRequest(workflow.Intent{
			Action:       "checkpoint_delete",
			CheckpointID: "checkpoint",
		}),
		Result: result,
	}
	if err := workflow.NewRepositoryInTx(tx).RecordAdmission(t.Context(), admission); err != nil {
		t.Fatal(err)
	}
	return admission
}
