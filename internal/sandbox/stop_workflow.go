package sandbox

import (
	"database/sql"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (s *Stops) stopProof(tx *sql.Tx, step StopStep) (machine.ResourceStep, machine.VMRecord, error) {
	source, err := machine.LoadResourceStep(s.ctx, tx, step.Input.SourceOperation)
	if err != nil {
		return source, machine.VMRecord{}, err
	}
	if source.Hash != step.Input.SourceHash || source.Input.SandboxID != step.Input.Request.SandboxID || source.Input.TenantID != step.Input.Request.TenantID || source.State.Witness != step.Input.Request.ExpectedInstance {
		return source, machine.VMRecord{}, fmt.Errorf("stop source history changed")
	}
	if err = s.proofs.VerifyGeneration(s.ctx, tx, source); err != nil {
		return source, machine.VMRecord{}, err
	}
	currentVM, err := machine.LoadVM(s.ctx, tx, source)
	if err != nil {
		return source, currentVM.Record, err
	}
	currentMachine, current, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
	record, err := LoadSandbox(s.ctx, tx, step.Input.Request.SandboxID, step.Input.Request.TenantID)
	if err != nil {
		return source, currentMachine, err
	}
	state := "provisioning"
	if step.Input.Lifecycle != "" {
		parent, err := LoadLifecycleStep(s.ctx, tx, step.Input.Lifecycle)
		if err != nil {
			return source, currentMachine, err
		}
		childOp, _, err := machine.LoadChildOperationInTx(s.ctx, tx, parent.OperationID, "stop")
		if err != nil {
			return source, currentMachine, err
		}
		fence, err := LifecycleFence(s.ctx, tx, record.ID)
		if err != nil {
			return source, currentMachine, err
		}
		if (parent.Input.Command.Action != "rollback" && parent.Input.Command.Action != "release") || workflow.IsTerminal(parent.Status) || parent.Input.OwnerTenantID != source.Input.TenantID || parent.Input.Source.OperationID != source.OperationID || parent.Input.Source.InputHash != source.Hash || parent.Input.SourceInstance != step.Input.Request.ExpectedInstance || childOp.ID != step.OperationID || fence != parent.OperationID {
			return source, currentMachine, fmt.Errorf("rollback stop no longer owns original instance")
		}
		state = parent.Input.Sandbox.State
	}
	if owner != step.OperationID || current != step.Input.Request.ExpectedInstance || currentMachine.Deleting || record.SourceOperation != source.OperationID || record.State != state || record.Instance != current {
		return source, currentMachine, fmt.Errorf("stop current instance or sandbox ownership changed")
	}
	projection, err := workflow.NewRepositoryInTx(tx).LoadProjectionSource(s.ctx, step.OperationID)
	if err != nil {
		return source, currentMachine, err
	}
	result := projection.Result
	if !projection.Request.Equal(step.Input.Request.operationRequest()) || projection.ScopeKind != "tenant" || projection.ScopeID != source.Input.TenantID || workflow.IsTerminal(projection.Status) || result.VMID != source.Candidate || result.SandboxID != source.Input.SandboxID {
		return source, currentMachine, fmt.Errorf("stop parent identity changed")
	}
	return source, currentMachine, nil
}

func (s *Stops) runStop(step StopStep) error {
	if workflow.IsTerminal(step.Status) {
		return nil
	}
	source, err := store.WithReadTx(s.ctx, s.store.Database, func(tx *sql.Tx) (machine.ResourceStep, error) {
		source, _, err := s.stopProof(tx, step)
		return source, err
	})
	if err != nil {
		return err
	}
	if step.Phase != "admitted" && step.Phase != "stop_intent" {
		return fmt.Errorf("stop phase unsupported")
	}
	if step.Phase == "admitted" {
		if err = store.WithWriteTx(s.ctx, s.store.Database, func(tx *sql.Tx) error {
			return workflow.AdvancePhase(s.ctx, tx, workflow.PhaseChange{
				OperationID:    step.OperationID,
				StepKey:        "stop",
				InputHash:      step.Hash,
				PreviousStatus: step.Status,
				PreviousPhase:  step.Phase,
				NextStatus:     "running",
				NextPhase:      "stop_intent",
			})
		}); err != nil {
			return err
		}
		step.Phase = "stop_intent"
		step.Status = "running"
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
	return store.WithWriteTx(s.ctx, s.store.Database, func(tx *sql.Tx) error {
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
		if err = machine.CompleteStop(s.ctx, tx, source.Candidate, step.Input.Request.ExpectedInstance, step.OperationID); err != nil {
			return err
		}
		operations := workflow.NewRepositoryInTx(tx)
		if err = workflow.AdvancePhase(s.ctx, tx, workflow.PhaseChange{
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
		return s.fault("stop_completion_before_commit")
	})
}
