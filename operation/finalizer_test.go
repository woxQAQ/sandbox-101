package operation_test

import (
	"context"
	"database/sql"
	"reflect"
	"slices"
	"testing"

	"github.com/woxQAQ/haven/internal/publication"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/operation"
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

	initial := operation.Result{
		SnapshotID: "original",
	}
	replaced := operation.Result{
		SnapshotID: "replacement",
	}
	failed := operation.Result{
		Error: "deletion failed",
	}
	for _, id := range []string{
		"failed",
		"kept",
		"replaced",
	} {
		recordFinalizerAdmission(t, tx, id, initial)
		if err := operation.NewInTx(tx).MarkRunning(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	want := []operation.State{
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
	finalizer := operation.NewFinalizer(func(ctx context.Context, readTx *sql.Tx, id string) (types.Operation, error) {
		if len(projected) == 0 {
			repo := operation.NewInTx(readTx)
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
		view, _, err := operation.ProjectionHeader(ctx, readTx, id)
		return view, err
	})
	if err := finalizer.Apply(ctx, tx,
		operation.SucceedWithResult("replaced", replaced),
		operation.Succeed("kept"),
		operation.Fail("failed", failed),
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
		view, err := operation.LoadTerminalView(ctx, db, state.ID)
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
	initial := operation.Result{
		SnapshotID: "original",
	}
	failed := operation.Result{
		SnapshotID: "partial",
		Error:      "deletion failed",
	}
	for _, tc := range []struct {
		status     string
		transition operation.Transition
		result     operation.Result
	}{
		{"succeeded", operation.Succeed("succeeded"), initial},
		{"failed", operation.Fail("failed", failed), failed},
	} {
		t.Run(tc.status, func(t *testing.T) {
			ctx := t.Context()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			admission := recordFinalizerAdmission(t, tx, tc.status, initial)
			view, _, err := operation.ProjectionHeader(ctx, tx, admission.ID)
			if err != nil {
				t.Fatal(err)
			}
			if view.Status != operation.StatusPending || !view.FinishedAt.IsZero() {
				t.Fatalf("new admission has status %q, finished at %v", view.Status, view.FinishedAt)
			}
			finalizer := operation.NewFinalizer(publication.Project)
			if err := finalizer.Apply(ctx, tx, tc.transition); err != nil {
				t.Fatal(err)
			}
			frozen, err := operation.LoadTerminalViewInTx(ctx, tx, admission.ID)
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
			replayed := operation.NewFinalizer(func(ctx context.Context, tx *sql.Tx, id string) (types.Operation, error) {
				t.Errorf("terminal transition projected %s again", id)
				return publication.Project(ctx, tx, id)
			})
			if err := replayed.Apply(ctx, retry, tc.transition); err == nil {
				t.Fatal("terminal transition accepted a replay")
			}
			if err := retry.Rollback(); err != nil {
				t.Fatal(err)
			}
			scope := operation.Scope{
				Kind: admission.ScopeKind,
				ID:   admission.ScopeID,
			}
			state, found, err := operation.New(db).FindByIdempotencyKey(ctx, scope, admission.Key, admission.Request)
			if err != nil || !found || state.ID != admission.ID || state.Status != tc.status || !reflect.DeepEqual(state.Result, tc.result) {
				t.Fatalf("idempotent lookup returned %+v, found=%t, err=%v", state, found, err)
			}
			delivered, err := operation.LoadTerminalView(ctx, db, state.ID)
			if err != nil || !reflect.DeepEqual(delivered, frozen) {
				t.Fatalf("delivery after replay = %+v, err=%v, want %+v", delivered, err, frozen)
			}
		})
	}
}

func recordFinalizerAdmission(t *testing.T, tx *sql.Tx, id string, result operation.Result) operation.Admission {
	t.Helper()
	admission := operation.Admission{
		ID:         id,
		Key:        id,
		ScopeKind:  operation.ScopeTenant,
		ScopeID:    "tenant",
		CallerRole: "tenant",
		Request: operation.CommandRequest(operation.Intent{
			Action:       "checkpoint_delete",
			CheckpointID: "checkpoint",
		}),
		Result: result,
	}
	if err := operation.NewInTx(tx).RecordAdmission(t.Context(), admission); err != nil {
		t.Fatal(err)
	}
	return admission
}
