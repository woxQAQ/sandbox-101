package machine

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

// AdmitStop is an internal resource boundary for an undelivered sandbox. Running
// Activated sessions require their separate deactivation/pause workflow.
func (s *Stops) AdmitStop(ctx context.Context, request StopRequest) (operation.State, error) {
	if s.collaborator.ReadSandbox == nil {
		return operation.State{},
			fmt.Errorf(
				"%w: required Stops capability port unavailable",

				errs.ErrManualRecovery)
	}

	return s.AdmitForParent(ctx, request, nil)
}

func (s *Stops) AdmitForParent(ctx context.Context, request StopRequest, parent ResourceParent) (operation.State, error) {
	if s.collaborator.ReadSandbox == nil {
		return operation.State{},
			fmt.Errorf(
				"%w: required Stops capability port unavailable",

				errs.ErrManualRecovery)
	}

	lifecycle, stopping := "", false
	if authority, ok := parent.(StopParentAuthority); ok {
		lifecycle, stopping = authority.StoppingOperation()
	}
	var empty operation.State
	if request.TenantID == "" || request.SandboxID == "" || request.ExpectedInstance == "" || request.Key == "" || len(request.Key) > 256 {
		return empty, fmt.Errorf("stop requires scoped sandbox, instance and key")
	}
	frozen := request.operationRequest()
	s.storeWriteMu.Lock()
	defer s.storeWriteMu.Unlock()
	closing := s.lifetime.Closing() || s.store.ManualRecovery
	if closing {
		return empty, fmt.Errorf("haven is closing")
	}
	tx, err := s.store.Database.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if existing, found, err := operation.NewInTx(tx).FindByIdempotencyKey(ctx, operation.Scope{
		Kind: "tenant",
		ID:   request.TenantID,
	}, request.Key, frozen); found || err != nil {
		if found && err == nil && !operation.IsTerminal(existing.Status) {
			s.dispatch(existing.ID)
		}
		return existing, err
	}
	sandbox, err := s.collaborator.ReadSandbox(ctx, tx, request.SandboxID, request.TenantID)
	if err != nil {
		return empty, err
	}
	if err = AllocationCleanupFence(ctx, tx, sandbox.VMID, parent); err != nil {
		return empty, err
	}
	if (sandbox.State != "provisioning" && (!stopping || sandbox.State != "running")) || sandbox.Instance != request.ExpectedInstance {
		return empty, fmt.Errorf("stop requires undelivered current sandbox instance")
	}
	source, err := LoadResourceStepInTx(ctx, tx, sandbox.SourceOperation)
	if err != nil {
		return empty, err
	}
	if err = s.proofs.VerifyGeneration(ctx, tx, source); err != nil {
		return empty, err
	}
	if _, err = s.proofs.GenerationHistory(ctx, tx, source); err != nil {
		return empty, err
	}
	currentMachine, instance, owner, err := LoadVMInTx(ctx, tx, source)
	if err != nil {
		return empty, err
	}
	if owner != "" || instance != request.ExpectedInstance || !currentMachine.Verified || !currentMachine.AgentReady || currentMachine.Deleting {
		return empty, fmt.Errorf("stop current ownership changed")
	}
	operations := operation.NewInTx(tx)
	accepted := operation.State{
		ID:     operation.NewID("op-"),
		Key:    request.Key,
		Status: "pending",
		Result: operation.Result{
			SandboxID: sandbox.ID,
			VMID:      sandbox.VMID,
		},
	}
	input := StopInput{
		Request:         request,
		SourceOperation: source.OperationID,
		SourceHash:      source.Hash,
	}
	input.Lifecycle = lifecycle
	if err = AdmitResourceParent(ctx, tx, parent, ResourceAdmission{
		Child:     accepted,
		Kind:      "stop",
		Candidate: sandbox.VMID,
		Request:   frozen,
	}); err != nil {
		return empty, err
	}
	payload := operation.Encode(input)
	if err = operations.RecordAdmission(ctx, operation.Admission{
		ID:        accepted.ID,
		ScopeKind: "tenant",
		ScopeID:   request.TenantID,
		Key:       request.Key,
		Request:   frozen,
		Result:    accepted.Result,
	}); err != nil {
		return empty, err
	}
	if err = operation.InsertPhaseStep(ctx, tx, operation.PhaseIntent{
		OperationID:         accepted.ID,
		StepKey:             "stop",
		Action:              "stop",
		Input:               payload,
		CandidateResourceID: sandbox.ID,
		ExpectedInstance:    request.ExpectedInstance,
		Status:              "pending",
		Phase:               "admitted",
	}); err != nil {
		return empty, err
	}
	if err = store.RequireOne(dbgen.New(tx).ClaimRunning(ctx, dbgen.ClaimRunningParams{
		ID:       sandbox.VMID,
		Instance: request.ExpectedInstance,
		Owner: sql.NullString{
			String: accepted.ID,
			Valid:  true,
		},
	})); err != nil {
		return empty, err
	}
	if err = tx.Commit(); err != nil {
		return empty, err
	}
	if err = s.fault("stop_admitted"); err != nil {
		return accepted, err
	}
	s.dispatch(accepted.ID)
	return accepted, nil
}
