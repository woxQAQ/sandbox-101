package sandbox

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (cc *CaptureCleanup) captureRawProof(tx *sql.Tx, step CaptureCleanupStep) error {
	current, err := LoadCaptureCleanup(cc.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, step) {
		return fmt.Errorf("raw capture cleanup intent changed")
	}
	capture := step.Input.Capture
	source := capture.Input.Source
	if err = machine.CaptureCleanupProof(cc.ctx, tx, capture, machine.CaptureCleanupTarget{
		VMID:     source.Candidate,
		Instance: source.State.Witness,
		Status:   "transferred",
	}); err != nil {
		return err
	}
	stopped, err := LoadStop(cc.ctx, tx, step.Input.Stop.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(stopped, step.Input.Stop) {
		return fmt.Errorf("raw capture original stop proof changed")
	}
	currentVM, err := machine.LoadVM(cc.ctx, tx, source)
	if err != nil {
		return err
	}
	vm, instance, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
	if owner != step.OperationID || instance != source.State.Witness || vm.Deleting || vm.AgentReady {
		return fmt.Errorf("raw capture current stopped ownership changed")
	}
	count, err := machine.CountVMSourceCaptureStep(cc.ctx, tx, source.Candidate, capture.OperationID)
	if err != nil || count != 1 {
		return fmt.Errorf("raw capture responsibility missing: %v", err)
	}
	projection, err := workflow.NewRepositoryInTx(tx).LoadProjectionSource(cc.ctx, step.OperationID)
	if err != nil {
		return err
	}
	result := projection.Result
	if workflow.IsTerminal(projection.Status) || projection.ScopeKind != "tenant" || projection.ScopeID != source.Input.TenantID || !projection.Request.Equal(step.Input.Request.operationRequest()) || result.SandboxID != source.Input.SandboxID || result.VMID != source.Candidate || result.SnapshotID != capture.Input.Snapshot.ID {
		return fmt.Errorf("raw capture operation authority changed")
	}
	return nil
}

func (cc *CaptureCleanup) checkCaptureRaw(step CaptureCleanupStep) error {
	_, err := store.WithReadTx(cc.ctx, cc.store.Database, func(tx *sql.Tx) (struct{}, error) {
		return struct{}{}, cc.captureRawProof(tx, step)
	})
	return err
}

func (cc *CaptureCleanup) captureRawReceipt(step *CaptureCleanupStep) (fsutil.DeletionIntent, error) {
	var intent fsutil.DeletionIntent
	capture := step.Input.Capture
	raw := capture.State.Boundary.Path
	intent, err := store.LoadDeletionReceipt(cc.ctx, cc.store.Database, step.OperationID, "capture_cleanup", raw)

	if err == nil {
		if step.Phase != "deleting" {
			return intent, fmt.Errorf("raw capture receipt outside deletion phase")
		}
		return intent, storage.VerifyPublishedCaptureRawDeletion(intent, raw, capture.State.Boundary)
	}
	if !errors.Is(err, sql.ErrNoRows) || step.Phase != "admitted" {
		return intent, fmt.Errorf("raw capture durable receipt missing: %w", err)
	}
	intent, err = storage.InspectPublishedCaptureRawDeletion(cc.ctx, cc.store.Directory, storage.CaptureRawDeletionTarget{
		Resource:    capture.Input.Source.Input.Resource,
		OperationID: capture.OperationID,
		Boundary:    capture.State.Boundary,
		Digests:     capture.State.Files,
	})
	if err != nil {
		return intent, err
	}
	if err = store.WithWriteTx(cc.ctx, cc.store.Database, func(tx *sql.Tx) error {
		if err = cc.captureRawProof(tx, *step); err != nil {
			return err
		}
		if err = store.RecordDeletionReceipt(cc.ctx, tx, step.OperationID, "capture_cleanup", intent); err != nil {
			return err
		}
		return workflow.AdvancePhase(cc.ctx, tx, workflow.PhaseChange{
			OperationID:    step.OperationID,
			StepKey:        "capture_cleanup",
			InputHash:      step.Hash,
			PreviousStatus: "pending",
			PreviousPhase:  step.Phase,
			NextStatus:     "running",
			NextPhase:      "deleting",
		})
	}); err != nil {
		return intent, err
	}
	step.Phase = "deleting"
	step.Status = "running"
	return intent, cc.fault("capture_cleanup_receipt")
}

func (cc *CaptureCleanup) runCaptureCleanup(step CaptureCleanupStep) error {
	if workflow.IsTerminal(step.Status) {
		return nil
	}
	if err := cc.checkCaptureRaw(step); err != nil {
		return err
	}
	source := step.Input.Capture.Input.Source
	if err := cc.inspectStoppedGenerations([]machine.ResourceStep{
		source,
	}); err != nil {
		return err
	}
	intent, err := cc.captureRawReceipt(&step)
	if err != nil {
		return err
	}
	paths, err := storage.ResumeDeletion(cc.ctx, cc.store.Directory, intent)
	if err != nil {
		return err
	}
	if err = storage.CheckLocalReaders(paths); err != nil {
		return err
	}
	if err = storage.CheckLocalReaderIdentities(intent); err != nil {
		return err
	}
	if err = cc.checkCaptureRaw(step); err != nil {
		return err
	}
	for _, path := range paths {
		if err = storage.RemoveDeletionFile(cc.ctx, cc.store.Directory, intent, path); err != nil {
			return err
		}
		if err = cc.fault("capture_cleanup_unlinked"); err != nil {
			return err
		}
	}
	if err = storage.RemoveDeletionDirectories(cc.ctx, cc.store.Directory, intent); err != nil {
		return err
	}
	if err = storage.CheckLocalReaderIdentities(intent); err != nil {
		return err
	}
	if err = cc.fault("capture_cleanup_files_removed"); err != nil {
		return err
	}
	if err = cc.inspectStoppedGenerations([]machine.ResourceStep{
		source,
	}); err != nil {
		return err
	}
	return cc.completeCaptureRaw(step, intent)
}

func (cc *CaptureCleanup) completeCaptureRaw(step CaptureCleanupStep, intent fsutil.DeletionIntent) error {
	return store.WithWriteTx(cc.ctx, cc.store.Database, func(tx *sql.Tx) error {
		if err := cc.captureRawProof(tx, step); err != nil {
			return err
		}
		capture := step.Input.Capture
		source := capture.Input.Source
		operations := workflow.NewRepositoryInTx(tx)
		if err := machine.CompleteTransferredCleanup(cc.ctx, tx, "capture:"+capture.OperationID, capture.OperationID); err != nil {
			return err
		}
		if err := machine.CompletePendingCleanup(cc.ctx, tx, "raw:"+step.OperationID, step.OperationID); err != nil {
			return err
		}
		if err := machine.ReleaseStoppedOwnership(cc.ctx, tx, source.Candidate, source.State.Witness, step.OperationID); err != nil {
			return err
		}
		if err := store.RetireDeletionReceipt(cc.ctx, tx, step.OperationID, "capture_cleanup", intent); err != nil {
			return err
		}
		if err := workflow.AdvancePhase(cc.ctx, tx, workflow.PhaseChange{
			OperationID:    step.OperationID,
			StepKey:        "capture_cleanup",
			InputHash:      step.Hash,
			PreviousStatus: "running",
			PreviousPhase:  step.Phase,
			NextStatus:     "succeeded",
			NextPhase:      "complete",
		}); err != nil {
			return err
		}
		if err := operations.MarkSucceeded(cc.ctx, step.OperationID); err != nil {
			return err
		}
		return cc.fault("capture_cleanup_completion_before_commit")
	})
}
