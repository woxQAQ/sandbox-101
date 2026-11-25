package machine

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

func (vr *VMReclamation) releaseGenerationSet(step ResourceStep) ([]ResourceStep, error) {
	vr.storeWriteMu.Lock()
	defer vr.storeWriteMu.Unlock()
	tx, err := vr.store.Database.BeginTx(vr.ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if _, err = vr.releaseProof(tx, step); err != nil {
		return nil, err
	}
	source, err := LoadResourceStepInTx(vr.ctx, tx, step.Input.SourceOperation)
	if err != nil {
		return nil, err
	}
	return vr.proofs.CleanupGenerations(vr.ctx, tx, source, quota.Holder{
		Kind: "cleanup",
		ID:   step.OperationID + ":resource",
	})
}

func (vr *VMReclamation) runRelease(step ResourceStep) error {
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
			if err = vr.fault("release_unlinked"); err != nil {
				return err
			}
		}
		if err = loom.RemoveDeletionDirectories(vr.ctx, vr.store.Directory, intent); err != nil {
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
	if _, err := os.Lstat(r.Dir); !os.IsNotExist(err) {
		return fmt.Errorf("release files are not proven absent: %v", err)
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

func (vr *VMReclamation) deletionIntent(step ResourceStep) (loom.DeletionIntent, error) {
	var intent loom.DeletionIntent
	intent, err := store.LoadDeletionReceipt(vr.ctx, vr.store.Database, step.OperationID, step.Key, step.Input.Resource.Dir)

	if err == nil {
		if intent.Format != 1 || intent.Path != step.Input.Resource.Dir || !intent.Dir {
			return intent, fmt.Errorf("deletion receipt differs from frozen candidate")
		}
		for _, capture := range step.Input.Captures {
			boundary := capture.State.Boundary
			if boundary == nil {
				return intent, fmt.Errorf("capture deletion witness missing")
			}
			if node, known := intent.Nodes["capture/"+capture.OperationID]; known && node != boundary.Parent {
				return intent, fmt.Errorf("deletion receipt differs from capture parent proof")
			}
		}
		if proof := step.Input.RestoreMaterials; proof != nil {
			version, _ := filepath.Rel(step.Input.Resource.Dir, filepath.Dir(step.Input.Resource.RestoreDir))
			fixed := map[string]loom.FileIdentity{
				version:              proof.Version,
				version + "/restore": proof.Restore,
			}
			for _, name := range loom.RestoreFileNames() {
				relative := version + "/restore/" + name
				if name == "disk.raw" {
					relative = version + "/disk.raw"
				}
				fixed[relative] = proof.Files[name].Identity
			}
			for relative, expected := range fixed {
				if node, known := intent.Nodes[relative]; known && node != expected {
					return intent, fmt.Errorf("deletion receipt differs from restore identity proof")
				}
			}
		}
		generations, err := vr.releaseGenerationSet(step)
		if err != nil {
			return intent, err
		}
		if err = VerifyGenerationDeletion(intent, generations); err != nil {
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
	intent, _, err = loom.InspectVMSetDeletion(vr.ctx, vr.store.Directory, GenerationDeletionMembers(generations), CaptureBoundaries(step))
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
	if _, err = vr.releaseProof(tx, step); err != nil {
		return intent, err
	}
	if err = store.RecordDeletionReceipt(vr.ctx, tx, step.OperationID, step.Key, intent); err != nil {
		return intent, err
	}
	if err = tx.Commit(); err != nil {
		return intent, err
	}
	if err = vr.store.Checkpoint(); err != nil {
		return intent, err
	}
	return intent, vr.fault("deletion_intent")
}

func (vr *VMReclamation) completeRelease(step ResourceStep) error {
	vr.storeWriteMu.Lock()
	defer vr.storeWriteMu.Unlock()
	tx, err := vr.store.Database.BeginTx(vr.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadResourceStepInTx(vr.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if operation.IsTerminal(current.Status) {
		return nil
	}
	if current.Hash != step.Hash || !reflect.DeepEqual(current.State, step.State) || current.State.Phase != "files_removed" {
		return fmt.Errorf("release completion intent changed")
	}
	if _, err = vr.releaseProof(tx, step); err != nil {
		return err
	}
	input := step.Input
	source, err := LoadResourceStepInTx(vr.ctx, tx, input.SourceOperation)
	if err != nil {
		return err
	}
	generations, err := vr.proofs.CleanupGenerations(vr.ctx, tx, source, quota.Holder{
		Kind: "cleanup",
		ID:   step.OperationID + ":resource",
	})
	if err != nil {
		return err
	}
	quotas := []struct {
		kind    string
		key     string
		source  string
		slots   int64
		storage int64
	}{}
	if input.SlotDestination == nil {
		quotas = append(quotas, struct {
			kind    string
			key     string
			source  string
			slots   int64
			storage int64
		}{input.SlotBudget.Kind, input.SandboxID, input.SlotOperation, input.SlotBudget.Units, 0})
	} else {
		if err = quota.TransferCostReference(vr.ctx, tx, quota.CostReference{
			TenantID:   input.TenantID,
			Kind:       "sandbox_slot",
			Key:        input.SandboxID,
			HolderKind: "cleanup",
			HolderID:   step.OperationID + ":resource",
		}, "active_use", SlotDestinationHolder(input.SlotDestination)); err != nil {
			return err
		}
	}
	for _, generation := range generations {
		quotas = append(quotas, struct {
			kind    string
			key     string
			source  string
			slots   int64
			storage int64
		}{"vm_disk", generation.Input.DiskKey, generation.OperationID, 0, generation.Input.Resource.Config.Shape.DiskMiB})
	}
	for _, charge := range quotas {
		if err = quota.RemoveCostReference(vr.ctx, tx, quota.CostReference{
			TenantID:   input.TenantID,
			Kind:       charge.kind,
			Key:        charge.key,
			HolderKind: "cleanup",
			HolderID:   step.OperationID + ":resource",
		}); err != nil {
			return err
		}
		if err = quota.RetireMatchingCost(vr.ctx, tx, quota.Cost{
			CostIdentity: quota.CostIdentity{
				TenantID:        input.TenantID,
				Kind:            charge.kind,
				Key:             charge.key,
				SourceOperation: charge.source,
			},
			Slots:      charge.slots,
			StorageMiB: charge.storage,
		}); err != nil {
			return err
		}
	}
	if err = quota.RemoveResourceReference(vr.ctx, tx, quota.ResourceReference{
		Kind:       "vm",
		ID:         step.Candidate,
		HolderKind: "cleanup",
		HolderID:   step.OperationID + ":resource",
	}); err != nil {
		return err
	}
	if err = quota.RemoveResourceReference(vr.ctx, tx, quota.ResourceReference{
		Kind:       "image",
		ID:         input.Resource.Config.Image,
		HolderKind: "vm",
		HolderID:   step.Candidate,
	}); err != nil {
		return err
	}
	for _, capture := range step.Input.Captures {
		if err = quota.RemoveResourceReference(vr.ctx, tx, quota.ResourceReference{
			Kind:       "image",
			ID:         capture.Input.Source.Input.Resource.Config.Image,
			HolderKind: "capture",
			HolderID:   capture.OperationID,
		}); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).CompleteTransferredCleanup(vr.ctx, dbgen.CompleteTransferredCleanupParams{
			ID:          "capture:" + capture.OperationID,
			OperationID: capture.OperationID,
		})); err != nil {
			return err
		}
	}
	if err = vr.proofs.RetireVMPolicy(vr.ctx, tx, generations, step.OperationID); err != nil {
		return err
	}
	for _, generation := range generations {
		if err = RetireGeneration(vr.ctx, tx, generation, vr.proofs.Snapshots()); err != nil {
			return err
		}
	}
	if err = quota.ReleaseReservation(vr.ctx, tx, "vm:"+step.Candidate); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).DeleteStopped(vr.ctx, dbgen.DeleteStoppedParams{
		ID:              step.Candidate,
		CurrentInstance: step.ExpectedInstance,
		OperationID: sql.NullString{
			String: step.OperationID,
			Valid:  true,
		},
	})); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).RetireDeletionReceipt(vr.ctx, dbgen.RetireDeletionReceiptParams{
		Path:        input.Resource.Dir,
		OperationID: step.OperationID,
		StepKey:     step.Key,
	})); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).CompletePendingCleanup(vr.ctx, dbgen.CompletePendingCleanupParams{
		ID:          "cleanup:" + step.OperationID,
		OperationID: step.OperationID,
	})); err != nil {
		return err
	}
	next := step.State
	next.Phase = "complete"
	if err = transitionResource(vr.ctx, tx, current, next, "succeeded"); err != nil {
		return err
	}
	if err = operation.NewInTx(tx).MarkSucceeded(vr.ctx, step.OperationID); err != nil {
		return err
	}
	if err = vr.handoff.CompleteRelease(vr.ctx, tx, step); err != nil {
		return err
	}
	if err = vr.fault("release_completion_before_commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if err = vr.store.Checkpoint(); err != nil {
		return err
	}
	return vr.fault("release_completed")
}

func (vr *VMReclamation) markRelease(step *ResourceStep, phase string) error {
	next := step.State
	next.Phase = phase
	vr.storeWriteMu.Lock()
	defer vr.storeWriteMu.Unlock()
	tx, err := vr.store.Database.BeginTx(vr.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if _, err = vr.releaseProof(tx, *step); err != nil {
		return err
	}
	if err = transitionResource(vr.ctx, tx, *step, next, "running"); err != nil {
		return err
	}
	if phase == "stopped" {
		_, _, _, err := LoadVMInTx(vr.ctx, tx, *step)
		if err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).RecordStopped(vr.ctx, dbgen.RecordStoppedParams{
			ID:              step.Candidate,
			CurrentInstance: step.ExpectedInstance,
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
	if err = vr.store.Checkpoint(); err != nil {
		return err
	}
	return vr.fault("step_" + phase)
}
