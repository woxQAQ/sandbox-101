package machine

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

func (vr *VMReclamation) markDiscard(step *DiscardStep, phase string) error {
	vr.storeWriteMu.Lock()
	defer vr.storeWriteMu.Unlock()
	tx, err := vr.store.Database.BeginTx(vr.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	_, err = vr.discardProof(vr.ctx, tx, *step)
	if err != nil {
		return err
	}
	next := DiscardState{
		Phase: phase,
	}
	if err = operation.AdvancePhase(vr.ctx, tx, operation.PhaseChange{
		OperationID:    step.OperationID,
		StepKey:        "discard",
		InputHash:      step.Hash,
		PreviousStatus: step.Status,
		PreviousPhase:  step.State.Phase,
		NextStatus:     "running",
		NextPhase:      next.Phase,
	}); err != nil {
		return err
	}
	if phase == "stopped" {
		if err = store.RequireOne(dbgen.New(tx).RecordStopped(vr.ctx, dbgen.RecordStoppedParams{
			ID:              step.Input.Source.Candidate,
			CurrentInstance: step.Input.CurrentInstance,
			OperationID: sql.NullString{
				String: step.OperationID,
				Valid:  true,
			},
		})); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	step.State, step.Status = next, "running"
	return vr.fault("discard_" + phase)
}

func (vr *VMReclamation) discardGenerationSet(step DiscardStep) ([]ResourceStep, error) {
	vr.storeWriteMu.Lock()
	defer vr.storeWriteMu.Unlock()
	tx, err := vr.store.Database.BeginTx(vr.ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if _, err = vr.discardProof(vr.ctx, tx, step); err != nil {
		return nil, err
	}
	return vr.proofs.CleanupGenerations(vr.ctx, tx, step.Input.Source, CostHolder{
		Kind: "cleanup",
		ID:   step.OperationID + ":discard",
	})
}

func (vr *VMReclamation) runDiscard(step DiscardStep) error {
	if operation.IsTerminal(step.Status) {
		return nil
	}
	generations, err := vr.discardGenerationSet(step)
	if err != nil {
		return err
	}
	vr.storeWriteMu.Lock()
	tx, err := vr.store.Database.BeginTx(vr.ctx, nil)
	if err == nil {
		_, err = vr.discardProof(vr.ctx, tx, step)
		err = errors.Join(err, tx.Rollback())
	}
	vr.storeWriteMu.Unlock()
	if err != nil {
		return err
	}
	r := step.Input.Source.Input.Resource
	if step.State.Phase == "admitted" {
		if err = vr.markDiscard(&step, "stop_intent"); err != nil {
			return err
		}
	}
	if step.State.Phase == "stop_intent" {
		// All journal-owned instances stop before inspection authorizes mutation.
		for _, generation := range slices.Backward(generations) {
			if err = vr.backend.Stop(vr.ctx, generation.Input.Resource); err != nil {
				return err
			}
		}
		for _, generation := range generations {
			observation, err := vr.backend.Inspect(vr.ctx, generation.Input.Resource)
			if err != nil {
				return err
			}
			if observation.Alive {
				return fmt.Errorf("%w: discard known instance exit unconfirmed", errs.ErrUnknown)
			}
		}
		observation, err := vr.backend.Inspect(vr.ctx, r)
		if err != nil {
			return err
		}
		if observation.Alive {
			return fmt.Errorf("%w: discard cannot prove candidate exit", errs.ErrUnknown)
		}
		for _, generation := range generations {
			if err = vr.backend.SetNetworkEnabled(vr.ctx, generation.Input.Resource, false); err != nil {
				return err
			}
		}
		observation, err = vr.backend.Inspect(vr.ctx, r)
		if err != nil {
			return err
		}
		if observation.Alive || observation.Network {
			return fmt.Errorf("%w: discard device shutdown unconfirmed", errs.ErrUnknown)
		}
		if err = vr.fault("discard_effect_stopped"); err != nil {
			return err
		}
		if err = vr.markDiscard(&step, "stopped"); err != nil {
			return err
		}
	}
	if step.State.Phase == "stopped" {
		if err = vr.markDiscard(&step, "remove_intent"); err != nil {
			return err
		}
	}
	if step.State.Phase == "remove_intent" {
		for _, generation := range generations {
			if err = vr.backend.Remove(vr.ctx, generation.Input.Resource); err != nil {
				return err
			}
		}
		observation, err := vr.backend.Inspect(vr.ctx, r)
		if err != nil {
			return err
		}
		if observation.Alive || observation.Network {
			return fmt.Errorf("%w: discard host removal unconfirmed", errs.ErrUnknown)
		}
		if err = vr.fault("discard_effect_removed"); err != nil {
			return err
		}
		if err = vr.markDiscard(&step, "removed"); err != nil {
			return err
		}
	}
	if step.State.Phase == "removed" {
		if err = vr.inspectStoppedGenerations(generations); err != nil {
			return err
		}
		intent, err := vr.discardDeletion(step)
		if err != nil {
			return err
		}
		paths, err := loom.ResumeDeletion(vr.ctx, vr.store.Directory, intent)
		if err != nil {
			return err
		}
		if err = loom.CheckLocalReaders(paths); err != nil {
			return err
		}
		for _, path := range paths {
			if err = loom.RemoveDeletionFile(vr.ctx, vr.store.Directory, intent, path); err != nil {
				return err
			}
			if err = vr.fault("discard_unlinked"); err != nil {
				return err
			}
		}
		if err = loom.RemoveDeletionDirectories(vr.ctx, vr.store.Directory, intent); err != nil {
			return err
		}
		if err = vr.fault("discard_effect_files_removed"); err != nil {
			return err
		}
		if err = vr.markDiscard(&step, "files_removed"); err != nil {
			return err
		}
	}
	if step.State.Phase != "files_removed" {
		return fmt.Errorf("unknown discard phase")
	}
	if _, err = os.Lstat(r.Dir); !os.IsNotExist(err) {
		return fmt.Errorf("discard candidate files not proven absent: %v", err)
	}
	observation, err := vr.backend.Inspect(vr.ctx, r)
	if err != nil {
		return err
	}
	if observation.Alive || observation.Network {
		return fmt.Errorf("%w: discard absence proof no longer matches host", errs.ErrUnknown)
	}
	if err = vr.inspectStoppedGenerations(generations); err != nil {
		return err
	}
	return vr.completeDiscard(step)
}

func (vr *VMReclamation) discardDeletion(step DiscardStep) (loom.DeletionIntent, error) {
	var intent loom.DeletionIntent
	source := step.Input.Source
	r := source.Input.Resource
	intent, err := store.LoadDeletionReceipt(vr.ctx, vr.store.Database, step.OperationID, "discard", r.Dir)

	if err == nil {
		if intent.Format != 1 || intent.Path != r.Dir || !intent.Dir {
			return intent, fmt.Errorf("discard deletion receipt changed")
		}
		for relative, expected := range generationFixedNodes(source) {
			if actual, known := intent.Nodes[relative]; known && actual != expected {
				return intent, fmt.Errorf("discard receipt differs from original identity")
			}
		}
		generations, err := vr.discardGenerationSet(step)
		if err != nil {
			return intent, err
		}
		if err = verifyGenerationDeletion(intent, generations); err != nil {
			return intent, err
		}
		return intent, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return intent, err
	}
	generations, err := vr.discardGenerationSet(step)
	if err != nil {
		return intent, err
	}
	intent, _, err = loom.InspectVMSetDeletion(vr.ctx, vr.store.Directory, generationDeletionMembers(generations), nil)
	if err != nil {
		return intent, err
	}
	vr.storeWriteMu.Lock()
	defer vr.storeWriteMu.Unlock()
	tx, err := vr.store.Database.BeginTx(vr.ctx, nil)
	if err != nil {
		return intent, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if _, err = vr.discardProof(vr.ctx, tx, step); err != nil {
		return intent, err
	}
	if err = store.RecordDeletionReceipt(vr.ctx, tx, step.OperationID, "discard", intent); err != nil {
		return intent, err
	}
	if err = tx.Commit(); err != nil {
		return intent, err
	}
	return intent, vr.fault("discard_deletion_intent")
}

func (vr *VMReclamation) completeDiscard(step DiscardStep) error {
	vr.storeWriteMu.Lock()
	defer vr.storeWriteMu.Unlock()
	tx, err := vr.store.Database.BeginTx(vr.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadDiscard(vr.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if operation.IsTerminal(current.Status) {
		return nil
	}
	if current.Hash != step.Hash || !reflect.DeepEqual(current.State, step.State) || current.State.Phase != "files_removed" {
		return fmt.Errorf("discard completion identity changed")
	}
	if _, err = vr.discardProof(vr.ctx, tx, step); err != nil {
		return err
	}
	source, input := step.Input.Source, step.Input
	generations, err := vr.proofs.CleanupGenerations(vr.ctx, tx, source, CostHolder{
		Kind: "cleanup",
		ID:   step.OperationID + ":discard",
	})
	if err != nil {
		return err
	}
	quotas := []struct {
		kind      string
		key       string
		operation string
		slots     int64
		storage   int64
	}{
		{"pending_storage", source.OperationID + ":resource", source.OperationID, 0, source.Input.Resource.Config.Shape.DiskMiB},
		{source.Input.SlotBudget.Kind, input.Request.SandboxID, source.Input.SlotOperation, source.Input.SlotBudget.Units, 0},
	}
	for _, generation := range generations[:len(generations)-1] {
		quotas = append(quotas, struct {
			kind      string
			key       string
			operation string
			slots     int64
			storage   int64
		}{"vm_disk", generation.Input.DiskKey, generation.OperationID, 0, generation.Input.Resource.Config.Shape.DiskMiB})
	}
	for _, charge := range quotas {
		if charge.kind == source.Input.SlotBudget.Kind && source.Input.FailureSlotDestination != nil {
			// A frozen sleep destination keeps the slot charge; only its holder
			// moves back to the paused sandbox this discard reinstates.
			if err = vr.collaborator.ReturnSleepSlot(vr.ctx, tx, source.Input.FailureSlotDestination); err != nil {
				return err
			}
		}
	}
	if err = vr.proofs.RetireVMPolicy(vr.ctx, tx, generations, step.OperationID); err != nil {
		return err
	}
	for _, generation := range generations {
		if err = retireGeneration(vr.ctx, tx, generation, vr.proofs.Snapshots()); err != nil {
			return err
		}
	}
	next := DiscardState{
		Phase: "complete",
	}
	// The guarded VM row delete below retires the logical runtime charge; the
	// retired generations already released their own peaks.
	if err = store.RequireOne(dbgen.New(tx).DeleteStopped(vr.ctx, dbgen.DeleteStoppedParams{
		ID:              source.Candidate,
		CurrentInstance: input.CurrentInstance,
		OperationID: sql.NullString{
			String: step.OperationID,
			Valid:  true,
		},
	})); err != nil {
		return err
	}
	operations := operation.NewInTx(tx)
	if err = store.RequireOne(dbgen.New(tx).RetireDeletionReceipt(vr.ctx, dbgen.RetireDeletionReceiptParams{
		Path:        source.Input.Resource.Dir,
		OperationID: step.OperationID,
		StepKey:     "discard",
	})); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).CompleteTransferredCleanup(vr.ctx, dbgen.CompleteTransferredCleanupParams{
		ID:          "blocked:" + source.OperationID,
		OperationID: source.OperationID,
	})); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).CompletePendingCleanup(vr.ctx, dbgen.CompletePendingCleanupParams{
		ID:          "discard:" + step.OperationID,
		OperationID: step.OperationID,
	})); err != nil {
		return err
	}
	// Each charge retires only after every business row that could answer for it
	// is gone: the failed step's budget, the ancestor generations and this step's
	// own cleanup. A frozen sleep slot is kept for the reinstated sandbox.
	for _, charge := range quotas {
		if charge.kind == source.Input.SlotBudget.Kind && source.Input.FailureSlotDestination != nil {
			continue
		}
		cost := quota.CostIdentity{
			TenantID:        input.Request.TenantID,
			Kind:            charge.kind,
			Key:             charge.key,
			SourceOperation: charge.operation,
		}
		count, err := CountCostHolders(vr.ctx, tx, cost)
		if err != nil || count != 0 {
			return fmt.Errorf("discard cost custody changed: %v", err)
		}
		if err = quota.RetireMatchingCost(vr.ctx, tx, quota.Cost{
			CostIdentity: cost,
			Slots:        charge.slots,
			StorageMiB:   charge.storage,
		}); err != nil {
			return err
		}
	}
	if err = operation.AdvancePhase(vr.ctx, tx, operation.PhaseChange{
		OperationID:    step.OperationID,
		StepKey:        "discard",
		InputHash:      step.Hash,
		PreviousStatus: "running",
		PreviousPhase:  step.State.Phase,
		NextStatus:     "succeeded",
		NextPhase:      next.Phase,
	}); err != nil {
		return err
	}
	if err = operations.MarkSucceeded(vr.ctx, step.OperationID); err != nil {
		return err
	}
	if source.Input.FailureSlotDestination != nil {
		if err = vr.collaborator.ReinstatePausedSandbox(vr.ctx, tx, source.Input.FailureSlotDestination); err != nil {
			return err
		}
	}
	if err = vr.fault("discard_completion_before_commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return vr.fault("discard_completed")
}
