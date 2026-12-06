package sandbox

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (cc *CaptureCleanup) Admit(ctx context.Context, request CaptureCleanupRequest, parent machine.ResourceParent) (workflow.State, error) {
	var empty workflow.State
	if request.TenantID == "" || request.Key == "" || len(request.Key) > 256 || !storage.ValidResourceID(request.CaptureOperationID, "op-") || !storage.ValidResourceID(request.StopOperationID, "op-") {
		return empty, fmt.Errorf("%w: raw capture cleanup requires original capture and stop proof", errs.ErrInvalid)
	}
	frozen := request.operationRequest()
	var accepted, conflictState workflow.State
	replayed := false
	err := store.WithWriteTxIf(ctx, cc.store.Database, cc.admissionGate.Check, func(tx *sql.Tx) error {
		if existing, found, err := workflow.NewRepositoryInTx(tx).FindByIdempotencyKey(ctx, workflow.Scope{
			Kind: "tenant",
			ID:   request.TenantID,
		}, request.Key, frozen); found || err != nil {
			if err != nil {
				conflictState = existing
				return err
			}
			accepted = existing
			replayed = true
			return nil
		}
		capture, err := machine.LoadCapture(ctx, tx, request.CaptureOperationID)
		if err != nil {
			return err
		}
		if err = machine.AllocationCleanupFence(ctx, tx, capture.SourceVMID(), parent); err != nil {
			return err
		}
		if authority, ok := parent.(captureCleanupParentAuthority); ok {
			if err = authority.VerifyCaptureCleanup(ctx, tx, capture, request.StopOperationID); err != nil {
				return err
			}
		}
		stopped, err := LoadStop(ctx, tx, request.StopOperationID)
		if err != nil {
			return err
		}
		if capture.Input.Request.TenantID != request.TenantID || stopped.Status != "succeeded" || stopped.Phase != "complete" || stopped.Input.SourceOperation != capture.Input.Source.OperationID || stopped.Input.SourceHash != capture.Input.Source.Hash || stopped.Input.Request.ExpectedInstance != capture.Input.Request.ExpectedInstance || stopped.Input.Request.TenantID != request.TenantID || stopped.Input.Request.SandboxID != capture.Input.Request.SandboxID {
			return fmt.Errorf("%w: raw capture stop proof differs from captured generation", errs.ErrConflict)
		}
		if err = machine.CaptureCleanupProof(ctx, tx, capture, machine.CaptureCleanupTarget{
			VMID:     capture.SourceVMID(),
			Instance: capture.Input.Request.ExpectedInstance,
			Status:   "pending",
		}); err != nil {
			return err
		}
		source, err := machine.LoadResourceStep(ctx, tx, capture.Input.Source.OperationID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(source, capture.Input.Source) {
			return fmt.Errorf("%w: raw capture source history changed", errs.ErrConflict)
		}
		currentVM, err := machine.LoadVM(ctx, tx, source)
		if err != nil {
			return err
		}
		currentMachine, instance, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
		if owner != "" || instance != source.State.Witness || currentMachine.Deleting || currentMachine.AgentReady || !currentMachine.Verified {
			return fmt.Errorf("%w: raw capture source is not stopped and unowned", errs.ErrConflict)
		}
		sandboxRecord, err := LoadSandbox(ctx, tx, capture.Input.Request.SandboxID, request.TenantID)
		if err != nil {
			return err
		}
		if sandboxRecord.SourceOperation != source.OperationID || sandboxRecord.Instance != source.State.Witness || sandboxRecord.VMID != source.Candidate {
			return fmt.Errorf("%w: raw capture source ownership changed", errs.ErrConflict)
		}
		operations := workflow.NewRepositoryInTx(tx)
		state := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SandboxID:  sandboxRecord.ID,
				VMID:       source.Candidate,
				SnapshotID: capture.Input.Snapshot.ID,
			},
		}
		input := CaptureCleanupInput{
			Request: request,
			Capture: capture,
			Stop:    stopped,
		}
		payload := workflow.Encode(input)
		if err = machine.AdmitResourceParent(ctx, tx, parent, machine.ResourceAdmission{
			Child:     state,
			Kind:      "capture_cleanup",
			Candidate: source.Candidate,
			Request:   frozen,
		}); err != nil {
			return err
		}
		if err = operations.RecordAdmission(ctx, workflow.Admission{
			ID:        state.ID,
			ScopeKind: "tenant",
			ScopeID:   request.TenantID,
			Key:       request.Key,
			Request:   frozen,
			Result:    state.Result,
		}); err != nil {
			return err
		}
		if err = workflow.InsertPhaseStep(ctx, tx, workflow.PhaseIntent{
			OperationID:         state.ID,
			StepKey:             "capture_cleanup",
			Action:              "capture_cleanup",
			Input:               payload,
			CandidateResourceID: source.Candidate,
			ExpectedInstance:    source.State.Witness,
			Status:              "pending",
			Phase:               "admitted",
		}); err != nil {
			return err
		}
		if err = machine.TransferPendingCleanupResource(ctx, tx, "capture:"+capture.OperationID, capture.OperationID, "capture", source.Candidate); err != nil {
			return err
		}
		if err = machine.InsertCleanupIntent(ctx, tx, machine.CleanupIntent{
			ID:           "raw:" + state.ID,
			ResourceKind: "capture_raw",
			ResourceID:   source.Candidate,
			WitnessHash:  workflow.Digest(payload),
			OperationID:  state.ID,
			StepKey:      "capture_cleanup",
		}); err != nil {
			return err
		}
		if err = machine.ClaimStopped(ctx, tx, source.Candidate, source.State.Witness, state.ID); err != nil {
			return err
		}
		if err = cc.fault("capture_cleanup_admission_before_commit"); err != nil {
			return err
		}
		accepted = state
		return nil
	})
	if err != nil {
		return conflictState, err
	}
	if replayed {
		if !workflow.IsTerminal(accepted.Status) {
			cc.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	cc.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}

// captureCleanupParentAuthority verifies a frozen rollback's raw capture and
// original stop child before resource cleanup admission. It performs no effects.
type captureCleanupParentAuthority interface {
	// VerifyCaptureCleanup checks the parent's authority over this capture and stop in the caller's transaction.
	VerifyCaptureCleanup(ctx context.Context, tx *sql.Tx, capture machine.CaptureStep, stopOperationID string) error
}
