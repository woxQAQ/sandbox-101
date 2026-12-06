package sandbox

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/storage"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (p *provisioningExec) runCold(step machine.ResourceStep) error {
	if _, err := store.WithReadTx(p.ctx, p.store.Database, func(tx *sql.Tx) (struct{}, error) {
		_, _, _, err := verifyProvisionIntent(p.proofs, p.ctx, tx, step)
		return struct{}{}, err
	}); err != nil {
		return err
	}
	r := step.Input.Resource
	if err := image.VerifyFiles(step.Input.Image, r.ImageDir); err != nil {
		return err
	}
	if step.State.Phase == "admitted" {
		if err := p.markPhase(&step, "prepare_intent"); err != nil {
			return err
		}
	}
	if step.State.Phase == "prepare_intent" {
		before, err := p.backend.Inspect(p.ctx, r)
		if err != nil {
			return err
		}
		if before.Alive {
			return fmt.Errorf("live candidate lacks a durable launch intent")
		}
		if err := p.backend.Prepare(p.ctx, r); err != nil {
			return p.failStep(step, err)
		}
		if err := p.fault("effect_prepared"); err != nil {
			return err
		}
		if err := p.markPhase(&step, "prepared"); err != nil {
			return err
		}
	}
	if step.State.Phase == "prepared" {
		before, err := p.backend.Inspect(p.ctx, r)
		if err != nil {
			return err
		}
		if before.Alive {
			return fmt.Errorf("live candidate lacks a durable launch intent")
		}
		if err := p.markPhase(&step, "launch_intent"); err != nil {
			return err
		}
	}
	return p.startCandidate(step, false)
}

func (p *provisioningExec) startCandidate(step machine.ResourceStep, restore bool) error {
	r := step.Input.Resource
	if step.State.Phase != "launch_intent" && step.State.Phase != "launched" && step.State.Phase != "booted" && step.State.Phase != "agent_ready" {
		return fmt.Errorf("unknown cold resource phase")
	}
	if step.State.DiskIdentity == nil {
		return fmt.Errorf("prepared cold disk proof missing")
	}
	if err := storage.VerifyWritableDisk(r, *step.State.DiskIdentity); err != nil {
		return err
	}
	observation, err := p.backend.Inspect(p.ctx, r)
	if err != nil {
		return err
	}
	if observation.Network {
		if err = p.backend.SetNetworkEnabled(p.ctx, r, false); err != nil {
			return err
		}
	}
	if !observation.Alive {
		if step.State.Phase != "launch_intent" {
			return p.failStep(step, fmt.Errorf("%w: previous candidate exited; refusing another launch", errs.ErrUnknown))
		}
		if err = p.backend.SetNetworkEnabled(p.ctx, r, false); err != nil {
			return p.failStep(step, err)
		}
		if err = p.backend.Launch(p.ctx, r, restore); err != nil {
			return p.failStep(step, err)
		}
		if err = p.fault("effect_launched"); err != nil {
			return err
		}
	}
	if step.State.Phase == "launch_intent" {
		if err = p.markPhase(&step, "launched"); err != nil {
			return err
		}
	}
	if step.State.Phase == "launched" {
		if err = p.backend.Boot(p.ctx, r, restore); err != nil {
			return p.failStep(step, err)
		}
		if err = p.markPhase(&step, "booted"); err != nil {
			return err
		}
	}
	if err = p.backend.Agent(p.ctx, r, restore); err != nil {
		networkErr := p.backend.SetNetworkEnabled(p.ctx, r, false)
		stopErr := p.backend.Stop(p.ctx, r)
		return p.failStep(step, errors.Join(err, networkErr, stopErr))
	}
	if step.State.Phase != "agent_ready" {
		if err = p.markPhase(&step, "agent_ready"); err != nil {
			return err
		}
	}
	observation, err = p.backend.Inspect(p.ctx, r)
	if err != nil {
		return err
	}
	if !observation.Alive || !observation.Booted || !observation.Configured || observation.Paused || observation.Network || observation.PID <= 0 || observation.StartTime == 0 {
		return p.failStep(step, fmt.Errorf("%w: candidate is not verified System ready with network off", errs.ErrUnknown))
	}
	if restore {
		if step.Input.Restore == nil || !step.State.BackingReady {
			return fmt.Errorf("restore start lacks backing handoff")
		}
		if err := storage.VerifyRestoreMaterials(step.State.Materials, r, step.Input.Restore.Snapshot.Manifest.Files, false); err != nil {
			return p.failStep(step, err)
		}
	}
	if err = storage.VerifyWritableDisk(r, *step.State.DiskIdentity); err != nil {
		return err
	}
	return p.completeCold(step, observation)
}

func (p *provisioningExec) markPhase(step *machine.ResourceStep, phase string) error {
	next := step.State
	next.Phase = phase
	if step.Action == "cold_start" && phase == "prepared" {
		identity, err := storage.InspectWritableDisk(step.Input.Resource)
		if err != nil {
			return err
		}
		next.DiskIdentity = &identity
	}
	if err := store.WithWriteTx(p.ctx, p.store.Database, func(tx *sql.Tx) error {
		if _, _, _, err := verifyProvisionIntent(p.proofs, p.ctx, tx, *step); err != nil {
			return err
		}
		if err := machine.TransitionResource(p.ctx, tx, *step, next, "running"); err != nil {
			return err
		}
		if (step.Action == "cold_start" || step.Action == "clone" || step.Action == "restore") && (phase == "prepared" || phase == "launch_intent") {
			instance := ""
			if phase == "launch_intent" {
				instance = step.Input.Resource.Instance
			}
			if err := machine.RecordCreatedInstance(p.ctx, tx, step.Candidate, instance, step.OperationID); err != nil {
				return err
			}
		}
		if step.Action == "cold_start" && phase == "prepared" {
			if err := machine.RecordVersionDisk(p.ctx, tx, step, next.DiskIdentity); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	step.State, step.Status = next, "running"
	return p.fault("step_" + phase)
}

// Runtime failures fix the original public failure but retain the candidate,
// quota, reservation and dependency. SQL/inspection failures never call this
// path: they leave the original unfinished step available for inspection/replay.
func (p *provisioningExec) failStep(step machine.ResourceStep, cause error) error {
	if p.ctx.Err() != nil {
		return p.ctx.Err()
	}
	var exactErr error
	err := store.WithWriteTx(p.ctx, p.store.Database, func(tx *sql.Tx) error {
		current, err := machine.LoadResourceStep(p.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if workflow.IsTerminal(current.Status) {
			return nil
		}
		if current.Hash != step.Hash || !reflect.DeepEqual(current.State, step.State) {
			exactErr = fmt.Errorf("failed step ownership changed")
			return exactErr
		}
		next := step.State
		if step.Input.Restore != nil {
			next.RestoreBlocked = true
		}
		next.Error = "resource effect failed; responsibility retained for inspection"
		if err = failActivation(p.ctx, tx, step.OperationID); err != nil {
			exactErr = err
			return err
		}
		if err = machine.TransitionResource(p.ctx, tx, current, next, "failed"); err != nil {
			return err
		}
		status, result, err := workflow.NewRepositoryInTx(tx).StatusAndResult(p.ctx, step.OperationID)
		if err != nil {
			return err
		}
		if err = machine.InsertBlockedCleanup(p.ctx, tx, machine.CleanupIntent{
			ID:           "blocked:" + step.OperationID,
			ResourceKind: "vm",
			ResourceID:   step.Candidate,
			WitnessHash:  step.Hash,
			OperationID:  step.OperationID,
			StepKey:      step.Key,
		}); err != nil {
			return err
		}
		if !workflow.IsTerminal(status) {
			result.Error = next.Error
			if err = p.finalizer.Apply(p.ctx, tx, workflow.Fail(step.OperationID, result)); err != nil {
				return err
			}
		}
		return nil
	})
	if exactErr != nil {
		return exactErr
	}
	if err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func (p *provisioningExec) completeCold(step machine.ResourceStep, observation loomtypes.Observation) error {
	alreadyTerminal := false
	if err := store.WithWriteTx(p.ctx, p.store.Database, func(tx *sql.Tx) error {
		current, err := machine.LoadResourceStep(p.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if workflow.IsTerminal(current.Status) {
			alreadyTerminal = true
			return nil
		}
		if current.Hash != step.Hash || !reflect.DeepEqual(current.Input, step.Input) || !reflect.DeepEqual(current.State, step.State) || current.State.Phase != "agent_ready" || current.State.DiskIdentity == nil || current.State.Witness != "" {
			return fmt.Errorf("cold completion lacks its original ready candidate")
		}
		currentMachine, record, result, err := verifyProvisionIntent(p.proofs, p.ctx, tx, current)
		if err != nil {
			return err
		}
		r := currentMachine.Resource
		if err = machine.CompleteStart(p.ctx, tx, r.VMID, r.Instance, step.OperationID, &observation); err != nil {
			return err
		}
		if err = machine.PublishInstanceObservation(p.ctx, tx, r.VMID, step.OperationID, r, &observation); err != nil {
			return err
		}
		if err = publishSandboxInstance(p.ctx, tx, record, r.Instance); err != nil {
			return err
		}
		if err = tenant.AddCost(p.ctx, tx, tenant.Cost{
			CostIdentity: tenant.CostIdentity{
				TenantID:        record.TenantID,
				Kind:            "vm_disk",
				Key:             current.Input.DiskKey,
				SourceOperation: step.OperationID,
			},
			StorageMiB: r.Config.Shape.DiskMiB,
		}); err != nil {
			return err
		}
		// The sandbox row published above owns the disk charge; the staging budget
		// retires only after this step reaches its terminal state, and both proofs
		// name the business row that answers for the charge.
		next := current.State
		next.Phase, next.Witness, next.Observation = "complete", r.Instance, &observation
		if err = machine.TransitionResource(p.ctx, tx, current, next, "succeeded"); err != nil {
			return err
		}
		disk := tenant.CostIdentity{
			TenantID:        record.TenantID,
			Kind:            "vm_disk",
			Key:             current.Input.DiskKey,
			SourceOperation: step.OperationID,
		}
		count, err := CountCostHolder(p.ctx, tx, disk, machine.CostHolder{
			Kind: "active_use",
			ID:   "sandbox:" + record.ID,
		})
		if err != nil || count != 1 {
			return fmt.Errorf("started generation disk custody changed: %v", err)
		}
		pending := tenant.CostIdentity{
			TenantID:        record.TenantID,
			Kind:            "pending_storage",
			Key:             step.OperationID + ":resource",
			SourceOperation: step.OperationID,
		}
		count, err = countCostHolders(p.ctx, tx, pending)
		if err == nil && count == 1 {
			count, err = CountCostHolder(p.ctx, tx, pending, machine.CostHolder{
				Kind: "engine_dependency",
				ID:   step.OperationID + ":resource",
			})
		}
		if err != nil || count != 1 {
			return fmt.Errorf("provision staging custody changed: %d %v", count, err)
		}
		if err = tenant.RetireCostAtKey(p.ctx, tx, record.TenantID, "pending_storage", step.OperationID+":resource"); err != nil {
			return err
		}
		result.ResourceReady = true
		if err = workflow.NewRepositoryInTx(tx).MarkRunningWithResult(p.ctx, step.OperationID, result); err != nil {
			return err
		}
		return p.fault("completion_before_commit")
	}); err != nil {
		return err
	}
	if alreadyTerminal {
		return nil
	}
	return p.fault("step_completed")
}
