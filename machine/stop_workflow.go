package machine

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

func (s *Stops) stopProof(tx *sql.Tx, step StopStep) (ResourceStep, VMRecord, error) {
	source, err := LoadResourceStepInTx(s.ctx, tx, step.Input.SourceOperation)
	if err != nil {
		return source, VMRecord{}, err
	}
	if source.Hash != step.Input.SourceHash || source.Input.SandboxID != step.Input.Request.SandboxID || source.Input.TenantID != step.Input.Request.TenantID || source.State.Witness != step.Input.Request.ExpectedInstance {
		return source, VMRecord{}, fmt.Errorf("stop source history changed")
	}
	if err = s.proofs.VerifyGeneration(s.ctx, tx, source); err != nil {
		return source, VMRecord{}, err
	}
	currentMachine, current, owner, err := LoadVMInTx(s.ctx, tx, source)
	if err != nil {
		return source, currentMachine, err
	}
	record, err := s.collaborator.ReadSandbox(s.ctx, tx, step.Input.Request.SandboxID, step.Input.Request.TenantID)
	if err != nil {
		return source, currentMachine, err
	}
	state := "provisioning"
	if step.Input.Lifecycle != "" {
		state, err = s.collaborator.VerifyStopParent(s.ctx, tx, StopParentProof{
			Step:    step,
			Source:  source,
			Sandbox: record,
		})
		if err != nil {
			return source, currentMachine, err
		}
	}
	if owner != step.OperationID || current != step.Input.Request.ExpectedInstance || currentMachine.Deleting || record.SourceOperation != source.OperationID || record.State != state || record.Instance != current {
		return source, currentMachine, fmt.Errorf("stop current instance or sandbox ownership changed")
	}
	projection, err := operation.NewInTx(tx).LoadProjectionSource(s.ctx, step.OperationID)
	if err != nil {
		return source, currentMachine, err
	}
	result := projection.Result
	if !projection.Request.Equal(step.Input.Request.operationRequest()) || projection.ScopeKind != "tenant" || projection.ScopeID != source.Input.TenantID || operation.IsTerminal(projection.Status) || result.VMID != source.Candidate || result.SandboxID != source.Input.SandboxID {
		return source, currentMachine, fmt.Errorf("stop parent identity changed")
	}
	return source, currentMachine, nil
}

func (s *Stops) runStop(step StopStep) error {
	if operation.IsTerminal(step.Status) {
		return nil
	}
	s.storeWriteMu.Lock()
	tx, err := s.store.Database.BeginTx(s.ctx, nil)
	var source ResourceStep
	if err == nil {
		source, _, err = s.stopProof(tx, step)
		err = errors.Join(err, tx.Rollback())
	}
	s.storeWriteMu.Unlock()
	if err != nil {
		return err
	}
	if step.Phase != "admitted" && step.Phase != "stop_intent" {
		return fmt.Errorf("stop phase unsupported")
	}
	if step.Phase == "admitted" {
		if err = operation.AdvancePhase(s.ctx, s.store.Database, operation.PhaseChange{
			OperationID:    step.OperationID,
			StepKey:        "stop",
			InputHash:      step.Hash,
			PreviousStatus: step.Status,
			PreviousPhase:  step.Phase,
			NextStatus:     "running",
			NextPhase:      "stop_intent",
		}); err != nil {
			return err
		}
		step.Phase = "stop_intent"
	}
	r := source.Input.Resource
	if err = s.backend.Stop(s.ctx, r); err != nil {
		return err
	}
	observation, err := s.backend.Inspect(s.ctx, r)
	if err != nil {
		return err
	}
	if observation.Alive {
		return fmt.Errorf("stop exit unconfirmed")
	}
	if err = s.backend.SetNetworkEnabled(s.ctx, r, false); err != nil {
		return err
	}
	observation, err = s.backend.Inspect(s.ctx, r)
	if err != nil {
		return err
	}
	if observation.Alive || observation.Network {
		return fmt.Errorf("stop network/exit unconfirmed")
	}
	if err = s.fault("stop_effect_stopped"); err != nil {
		return err
	}
	s.storeWriteMu.Lock()
	defer s.storeWriteMu.Unlock()
	tx, err = s.store.Database.BeginTx(s.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadStop(s.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if current.Hash != step.Hash || current.Phase != step.Phase || !reflect.DeepEqual(current.Input, step.Input) {
		return fmt.Errorf("stop completion intent changed")
	}
	_, _, err = s.stopProof(tx, current)
	if err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).CompleteStop(s.ctx, dbgen.CompleteStopParams{
		ID:              source.Candidate,
		CurrentInstance: step.Input.Request.ExpectedInstance,
		OperationID: sql.NullString{
			String: step.OperationID,
			Valid:  true,
		},
	})); err != nil {
		return err
	}
	operations := operation.NewInTx(tx)
	if err = operation.AdvancePhase(s.ctx, tx, operation.PhaseChange{
		OperationID:    step.OperationID,
		StepKey:        "stop",
		InputHash:      step.Hash,
		PreviousStatus: "running",
		PreviousPhase:  step.Phase,
		NextStatus:     "succeeded",
		NextPhase:      "complete",
	}); err != nil {
		return err
	}
	if err = operations.MarkSucceeded(s.ctx, step.OperationID); err != nil {
		return err
	}
	if err = s.fault("stop_completion_before_commit"); err != nil {
		return err
	}
	return tx.Commit()
}
