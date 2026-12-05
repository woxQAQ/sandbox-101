package sandbox

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (vr *VMReclamation) releaseGenerationSet(step machine.ResourceStep) ([]machine.ResourceStep, error) {
	return store.WithReadTx(vr.ctx, vr.store.Database, func(tx *sql.Tx) ([]machine.ResourceStep, error) {
		if _, err := vr.releaseProof(tx, step); err != nil {
			return nil, err
		}
		source, err := machine.LoadResourceStepInTx(vr.ctx, tx, step.Input.SourceOperation)
		if err != nil {
			return nil, err
		}
		return vr.proofs.CleanupGenerations(vr.ctx, tx, source, machine.CostHolder{
			Kind: "cleanup",
			ID:   step.OperationID + ":resource",
		})
	})
}

func (vr *VMReclamation) runRelease(step machine.ResourceStep) error {
	generations, err := vr.releaseGenerationSet(step)
	if err != nil {
		return err
	}
	r := step.Input.Resource
	if step.State.Phase == "admitted" {
		if err := vr.markRelease(&step, "stop_intent"); err != nil {
			return err
		}
	}
	if step.State.Phase == "stop_intent" {
		for _, generation := range slices.Backward(generations) {
			if err := vr.backend.Stop(vr.ctx, generation.Input.Resource); err != nil {
				return err
			}
		}
		for _, generation := range generations {
			observation, err := vr.backend.Inspect(vr.ctx, generation.Input.Resource)
			if err != nil {
				return err
			}
			if observation.Alive {
				return fmt.Errorf("%w: release known instance exit unconfirmed", errs.ErrUnknown)
			}
		}
		for _, generation := range generations {
			if err := vr.backend.SetNetworkEnabled(vr.ctx, generation.Input.Resource, false); err != nil {
				return err
			}
		}
		observation, err := vr.backend.Inspect(vr.ctx, r)
		if err != nil {
			return err
		}
		if observation.Alive || observation.Network {
			return fmt.Errorf("%w: release exit or network shutdown unconfirmed", errs.ErrUnknown)
		}
		if err = vr.fault("effect_stopped"); err != nil {
			return err
		}
		if err = vr.markRelease(&step, "stopped"); err != nil {
			return err
		}
	}
	if step.State.Phase == "stopped" {
		if err := vr.markRelease(&step, "remove_intent"); err != nil {
			return err
		}
	}
	if step.State.Phase == "remove_intent" {
		for _, generation := range generations {
			if err := vr.backend.Remove(vr.ctx, generation.Input.Resource); err != nil {
				return err
			}
		}
		if err := vr.fault("effect_removed"); err != nil {
			return err
		}
		observation, err := vr.backend.Inspect(vr.ctx, r)
		if err != nil {
			return err
		}
		if observation.Alive || observation.Network {
			return fmt.Errorf("%w: backend removal remains unconfirmed", errs.ErrUnknown)
		}
		if err = vr.markRelease(&step, "removed"); err != nil {
			return err
		}
	}
	if step.State.Phase == "removed" {
		if err = vr.inspectStoppedGenerations(generations); err != nil {
			return err
		}
		intent, err := vr.deletionIntent(step)
		if err != nil {
			return err
		}
		paths, err := storage.ResumeDeletion(vr.ctx, vr.store.Directory, intent)
		if err != nil {
			return err
		}
		if err = storage.CheckLocalReaders(paths); err != nil {
			return err
		}
		for _, path := range paths {
			if err = storage.RemoveDeletionFile(vr.ctx, vr.store.Directory, intent, path); err != nil {
				return err
			}
			if err = vr.fault("release_unlinked"); err != nil {
				return err
			}
		}
		if err = storage.RemoveDeletionDirectories(vr.ctx, vr.store.Directory, intent); err != nil {
			return err
		}
		if err = vr.fault("effect_files_removed"); err != nil {
			return err
		}
		if err = vr.markRelease(&step, "files_removed"); err != nil {
			return err
		}
	}
	if step.State.Phase != "files_removed" {
		return fmt.Errorf("unknown release resource phase")
	}
	intent, err := store.LoadDeletionReceipt(vr.ctx, vr.store.Database, step.OperationID, step.Key, r.Dir)
	if err != nil {
		return fmt.Errorf("release lacks its recorded deletion intent: %w", err)
	}
	if err = storage.VerifyDeletionAbsence(intent); err != nil {
		return fmt.Errorf("release files are not proven absent: %w", err)
	}
	observation, err := vr.backend.Inspect(vr.ctx, r)
	if err != nil {
		return err
	}
	if observation.Alive || observation.Network {
		return fmt.Errorf("%w: release effect no longer matches absence proof", errs.ErrUnknown)
	}
	if err = vr.inspectStoppedGenerations(generations); err != nil {
		return err
	}
	return vr.completeRelease(step)
}

func (vr *VMReclamation) deletionIntent(step machine.ResourceStep) (fsutil.DeletionIntent, error) {
	var intent fsutil.DeletionIntent
	intent, err := store.LoadDeletionReceipt(vr.ctx, vr.store.Database, step.OperationID, step.Key, step.Input.Resource.Dir)

	if err == nil {
		for _, capture := range step.Input.Captures {
			if capture.State.Boundary == nil {
				return intent, fmt.Errorf("capture deletion witness missing")
			}
		}
		generations, err := vr.releaseGenerationSet(step)
		if err != nil {
			return intent, err
		}
		members := machine.GenerationDeletionMembers(generations)
		if err = storage.VerifyVMSetDeletion(vr.store.Directory, intent, members, captureBoundaries(step)); err != nil {
			return intent, err
		}
		return intent, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return intent, err
	}
	if step.Input.DiskIdentity == nil {
		return intent, fmt.Errorf("release lacks frozen disk identity")
	}
	generations, err := vr.releaseGenerationSet(step)
	if err != nil {
		return intent, err
	}
	intent, _, err = storage.InspectVMSetDeletion(vr.ctx, vr.store.Directory, machine.GenerationDeletionMembers(generations), captureBoundaries(step))
	if err != nil {
		return intent, err
	}
	if err = store.WithWriteTx(vr.ctx, vr.store.Database, func(tx *sql.Tx) error {
		if _, err = vr.releaseProof(tx, step); err != nil {
			return err
		}
		return store.RecordDeletionReceipt(vr.ctx, tx, step.OperationID, step.Key, intent)
	}); err != nil {
		return intent, err
	}
	return intent, vr.fault("deletion_intent")
}

func (vr *VMReclamation) completeRelease(step machine.ResourceStep) error {
	alreadyTerminal := false
	if err := store.WithWriteTx(vr.ctx, vr.store.Database, func(tx *sql.Tx) error {
		current, err := machine.LoadResourceStepInTx(vr.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if workflow.IsTerminal(current.Status) {
			alreadyTerminal = true
			return nil
		}
		if current.Hash != step.Hash || !reflect.DeepEqual(current.State, step.State) || current.State.Phase != "files_removed" {
			return fmt.Errorf("release completion intent changed")
		}
		if _, err = vr.releaseProof(tx, step); err != nil {
			return err
		}
		input := step.Input
		source, err := machine.LoadResourceStepInTx(vr.ctx, tx, input.SourceOperation)
		if err != nil {
			return err
		}
		generations, err := vr.proofs.CleanupGenerations(vr.ctx, tx, source, machine.CostHolder{
			Kind: "cleanup",
			ID:   step.OperationID + ":resource",
		})
		if err != nil {
			return err
		}
		for _, capture := range step.Input.Captures {
			if err = machine.CompleteTransferredCleanup(vr.ctx, tx, "capture:"+capture.OperationID, capture.OperationID); err != nil {
				return err
			}
		}
		if err = vr.proofs.RetireVMPolicy(vr.ctx, tx, generations, step.OperationID); err != nil {
			return err
		}
		for _, generation := range generations {
			if err = machine.RetireGeneration(vr.ctx, tx, generation, vr.proofs.Snapshots()); err != nil {
				return err
			}
		}
		// The guarded VM row delete below retires the logical runtime charge; the
		// retired generations already released their own peaks.
		if err = machine.DeleteStopped(vr.ctx, tx, step.Candidate, step.ExpectedInstance, step.OperationID); err != nil {
			return err
		}
		if err = machine.RetireDeletionReceipt(vr.ctx, tx, input.Resource.Dir, step.OperationID, step.Key); err != nil {
			return err
		}
		if err = machine.CompletePendingCleanup(vr.ctx, tx, "cleanup:"+step.OperationID, step.OperationID); err != nil {
			return err
		}
		// Cost retirement follows the last row that could answer for it: the slot
		// unless a frozen sleep/claim destination continues it, and every generation
		// disk once its generation is retired and this step no longer holds the VM.
		charges := []tenant.Cost{}
		if input.SlotDestination == nil {
			charges = append(charges, tenant.Cost{
				CostIdentity: tenant.CostIdentity{
					TenantID:        input.TenantID,
					Kind:            input.SlotBudget.Kind,
					Key:             input.SandboxID,
					SourceOperation: input.SlotOperation,
				},
				Slots: input.SlotBudget.Units,
			})
		}
		for _, generation := range generations {
			charges = append(charges, tenant.Cost{
				CostIdentity: tenant.CostIdentity{
					TenantID:        input.TenantID,
					Kind:            "vm_disk",
					Key:             generation.Input.DiskKey,
					SourceOperation: generation.OperationID,
				},
				StorageMiB: generation.Input.Resource.Config.Shape.DiskMiB,
			})
		}
		for _, charge := range charges {
			count, err := CountCostHolders(vr.ctx, tx, charge.CostIdentity)
			if err != nil || count != 0 {
				return fmt.Errorf("release cost custody changed: %v", err)
			}
			if err = tenant.RetireMatchingCost(vr.ctx, tx, charge); err != nil {
				return err
			}
		}
		next := step.State
		next.Phase = "complete"
		if err = machine.TransitionResource(vr.ctx, tx, current, next, "succeeded"); err != nil {
			return err
		}
		if err = workflow.NewInTx(tx).MarkSucceeded(vr.ctx, step.OperationID); err != nil {
			return err
		}
		if input.SlotDestination != nil && input.SlotDestination.Kind == "sleep" {
			parent, err := LoadLifecycleStep(vr.ctx, tx, input.SlotDestination.OperationID)
			if err != nil {
				return err
			}
			if parent.Input.Command.Action == "resume" {
				if err = reinstatePausedSandbox(vr.ctx, tx, input.SlotDestination); err != nil {
					return err
				}
			}
		}
		if input.SlotDestination != nil && input.SlotDestination.Kind == "claim" {
			if err = vr.warmCustody.RetireSelectedPoolInTx(vr.ctx, tx, step); err != nil {
				return err
			}
		}
		return vr.fault("release_completion_before_commit")
	}); err != nil {
		return err
	}
	if alreadyTerminal {
		return nil
	}
	return vr.fault("release_completed")
}

func (vr *VMReclamation) markRelease(step *machine.ResourceStep, phase string) error {
	next := step.State
	next.Phase = phase
	if err := store.WithWriteTx(vr.ctx, vr.store.Database, func(tx *sql.Tx) error {
		if _, err := vr.releaseProof(tx, *step); err != nil {
			return err
		}
		if err := machine.TransitionResource(vr.ctx, tx, *step, next, "running"); err != nil {
			return err
		}
		if phase == "stopped" {
			_, _, _, err := machine.LoadVMInTx(vr.ctx, tx, *step)
			if err != nil {
				return err
			}
			if err = machine.RecordStopped(vr.ctx, tx, step.Candidate, step.ExpectedInstance, step.OperationID); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	step.State, step.Status = next, "running"
	return vr.fault("step_" + phase)
}
