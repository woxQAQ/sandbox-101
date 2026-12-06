package workflow_test

import (
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestWorkersNotifyTargetsSingleOperation(t *testing.T) {
	lifetime := workflow.NewLifetime(t.Context())
	defer func() {
		_ = lifetime.Close(t.Context(), nil, nil)
	}()
	workers := workflow.NewWorkers(lifetime)

	watchA := workers.Notify("op-a")
	watchB := workers.Notify("op-b")

	if !workers.Start("op-a", func() error {
		return nil
	}) {
		t.Fatal("failed to start worker op-a")
	}
	select {
	case <-watchA:
	case <-time.After(2 * time.Second):
		t.Fatal("op-a completion did not wake its watcher")
	}
	select {
	case <-watchB:
		t.Fatal("op-a completion woke unrelated watcher op-b")
	default:
	}
}

func TestWorkersRetriedStateSurvivesOldEviction(t *testing.T) {
	lifetime := workflow.NewLifetime(t.Context())
	defer func() {
		_ = lifetime.Close(t.Context(), nil, nil)
	}()
	workers := workflow.NewWorkers(lifetime)

	sentinel := errors.New("retried failure")
	firstDone := workers.Notify("retried")
	if !workers.Start("retried", func() error {
		return errors.New("initial")
	}) {
		t.Fatal("failed to start initial run")
	}
	<-firstDone

	// Fill the completed queue almost to capacity, re-run "retried", then push
	// past capacity so the initial entry for "retried" is evicted while its
	// newer completion must remain visible.
	for i := range 4094 {
		id := fmt.Sprintf("fill-%d", i)
		done := workers.Notify(id)
		workers.Start(id, func() error {
			return nil
		})
		<-done
	}
	secondDone := workers.Notify("retried")
	if !workers.Start("retried", func() error {
		return sentinel
	}) {
		t.Fatal("failed to start retry run")
	}
	<-secondDone

	for i := range 32 {
		id := fmt.Sprintf("evict-%d", i)
		done := workers.Notify(id)
		workers.Start(id, func() error {
			return nil
		})
		<-done
	}

	state := workers.State("retried")
	if !state.Completed || !errors.Is(state.Err, sentinel) {
		t.Fatalf("eviction removed newer state for retried op: %+v", state)
	}
}

func TestWorkersBackoffDefersAndResetsOnAdvance(t *testing.T) {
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

	// Retryable failure schedules a future next_retry_at.
	workflow.RecordRetryBackoff(ctx, db, "op-backoff", errs.ErrUnknown)
	due, err = repo.ListDueIDsWithUnfinishedSteps(ctx, time.Now().UTC())
	if err != nil || len(due) != 0 {
		t.Fatalf("backed-off op still due immediately: %v, err=%v", due, err)
	}
	attempts, err := repo.MaxUnfinishedStepAttempts(ctx, "op-backoff")
	if err != nil || attempts != 1 {
		t.Fatalf("attempts = %d, err=%v, want 1", attempts, err)
	}

	// Once the backoff window passes, the op becomes due again.
	due, err = repo.ListDueIDsWithUnfinishedSteps(ctx, time.Now().UTC().Add(time.Second))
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
