package sandbox

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// AdmitStop is an internal resource boundary for an undelivered sandbox. Running
// Activated sessions require their separate deactivation/pause workflow.
func (s *Stops) AdmitStop(ctx context.Context, request StopRequest) (workflow.State, error) {
	return s.AdmitForParent(ctx, request, nil)
}

func (s *Stops) AdmitForParent(ctx context.Context, request StopRequest, parent machine.ResourceParent) (workflow.State, error) {
	lifecycle, stopping := "", false
	if authority, ok := parent.(stopParentAuthority); ok {
		lifecycle, stopping = authority.StoppingOperation()
	}
	var empty workflow.State
	if request.TenantID == "" || request.SandboxID == "" || request.ExpectedInstance == "" || request.Key == "" || len(request.Key) > 256 {
		return empty, fmt.Errorf("stop requires scoped sandbox, instance and key")
	}
	frozen := request.operationRequest()
	var accepted, conflictState workflow.State
	replayed := false
	err := store.WithWriteTxIf(ctx, s.store.Database, func() error {
		if s.store.ManualRecovery {
			return fmt.Errorf("%w: manual recovery mode does not authorize new effects", errs.ErrManualRecovery)
		}
		if s.lifetime.Closing() {
			return fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
		}
		return nil
	}, func(tx *sql.Tx) error {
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
		sandboxRecord, err := LoadSandbox(ctx, tx, request.SandboxID, request.TenantID)
		if err != nil {
			return err
		}
		if err = machine.AllocationCleanupFence(ctx, tx, sandboxRecord.VMID, parent); err != nil {
			return err
		}
		if (sandboxRecord.State != "provisioning" && (!stopping || sandboxRecord.State != "running")) || sandboxRecord.Instance != request.ExpectedInstance {
			return fmt.Errorf("stop requires undelivered current sandbox instance")
		}
		source, err := machine.LoadResourceStep(ctx, tx, sandboxRecord.SourceOperation)
		if err != nil {
			return err
		}
		if err = s.proofs.VerifyGeneration(ctx, tx, source); err != nil {
			return err
		}
		if _, err = s.proofs.GenerationHistory(ctx, tx, source); err != nil {
			return err
		}
		currentVM, err := machine.LoadVM(ctx, tx, source)
		if err != nil {
			return err
		}
		currentMachine, instance, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
		if owner != "" || instance != request.ExpectedInstance || !currentMachine.Verified || !currentMachine.AgentReady || currentMachine.Deleting {
			return fmt.Errorf("stop current ownership changed")
		}
		operations := workflow.NewRepositoryInTx(tx)
		state := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SandboxID: sandboxRecord.ID,
				VMID:      sandboxRecord.VMID,
			},
		}
		input := StopInput{
			Request:         request,
			SourceOperation: source.OperationID,
			SourceHash:      source.Hash,
		}
		input.Lifecycle = lifecycle
		if err = machine.AdmitResourceParent(ctx, tx, parent, machine.ResourceAdmission{
			Child:     state,
			Kind:      "stop",
			Candidate: sandboxRecord.VMID,
			Request:   frozen,
		}); err != nil {
			return err
		}
		payload := workflow.Encode(input)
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
			StepKey:             "stop",
			Action:              "stop",
			Input:               payload,
			CandidateResourceID: sandboxRecord.ID,
			ExpectedInstance:    request.ExpectedInstance,
			Status:              "pending",
			Phase:               "admitted",
		}); err != nil {
			return err
		}
		if err = machine.ClaimRunning(ctx, tx, sandboxRecord.VMID, request.ExpectedInstance, state.ID); err != nil {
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
			s.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	if err = s.fault("stop_admitted"); err != nil {
		return accepted, err
	}
	s.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}
