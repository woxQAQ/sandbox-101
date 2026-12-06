package workflow_test

import (
	"database/sql"
	"slices"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestRetryBackoffDefersAndResetsOnPhaseAdvance(t *testing.T) {
	ctx := t.Context()
	db := testfixture.OpenState(t).Database()
	repo := workflow.NewRepository(db)

	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		if err := workflow.NewRepositoryInTx(tx).RecordAdmission(ctx, admissionFor("op-backoff", workflow.CommandRequest(workflow.Intent{
			Action:       "checkpoint_delete",
			CheckpointID: "ckpt-1",
		}))); err != nil {
			return err
		}
		return workflow.InsertPhaseStep(ctx, tx, workflow.PhaseIntent{
			OperationID:         "op-backoff",
			StepKey:             "resource",
			Action:              "snapshot_delete",
			CandidateResourceID: "ckpt-1",
			Status:              "pending",
			Phase:               "pending",
			Input:               []byte(`{"snapshot_id":"ckpt-1"}`),
		})
	}); err != nil {
		t.Fatal(err)
	}

	// Unfailed step is immediately due.
	due, err := repo.ListDueIDsWithUnfinishedSteps(ctx, time.Now().UTC())
	if err != nil || !slices.Equal(due, []string{
		"op-backoff",
	}) {
		t.Fatalf("initial due list = %v, err=%v", due, err)
	}

	// Retryable failure schedules a future next_retry_at strictly after before.
	before := time.Now().UTC()
	workflow.RecordRetryBackoff(ctx, db, "op-backoff", errs.ErrUnknown)
	after := time.Now().UTC()
	due, err = repo.ListDueIDsWithUnfinishedSteps(ctx, before)
	if err != nil || len(due) != 0 {
		t.Fatalf("backed-off op still due at %v: %v, err=%v", before, due, err)
	}
	attempts, err := repo.MaxUnfinishedStepAttempts(ctx, "op-backoff")
	if err != nil || attempts != 1 {
		t.Fatalf("attempts = %d, err=%v, want 1", attempts, err)
	}

	// Once the backoff window passes, the op becomes due again.
	due, err = repo.ListDueIDsWithUnfinishedSteps(ctx, after.Add(time.Second))
	if err != nil || !slices.Equal(due, []string{
		"op-backoff",
	}) {
		t.Fatalf("op not due after backoff window: %v, err=%v", due, err)
	}

	// Advancing the phase resets attempts and next_retry_at so follow-up phases are immediately eligible.
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		return workflow.AdvancePhase(ctx, tx, workflow.PhaseChange{
			OperationID:    "op-backoff",
			StepKey:        "resource",
			InputHash:      workflow.Digest([]byte(`{"snapshot_id":"ckpt-1"}`)),
			PreviousStatus: "pending",
			PreviousPhase:  "pending",
			NextStatus:     "running",
			NextPhase:      "deleting",
		})
	}); err != nil {
		t.Fatal(err)
	}
	attempts, err = repo.MaxUnfinishedStepAttempts(ctx, "op-backoff")
	if err != nil || attempts != 0 {
		t.Fatalf("attempts after phase advance = %d, err=%v, want 0", attempts, err)
	}
	due, err = repo.ListDueIDsWithUnfinishedSteps(ctx, time.Now().UTC())
	if err != nil || !slices.Equal(due, []string{
		"op-backoff",
	}) {
		t.Fatalf("op not immediately due after phase advance: %v, err=%v", due, err)
	}
}
