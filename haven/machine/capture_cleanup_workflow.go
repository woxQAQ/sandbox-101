package machine

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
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
	if err = CaptureCleanupProof(cc.ctx, tx, capture, CaptureCleanupTarget{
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
	vm, instance, owner, err := LoadVMInTx(cc.ctx, tx, source)
	if err != nil {
		return err
	}
	if owner != step.OperationID || instance != source.State.Witness || vm.Deleting || vm.AgentReady {
		return fmt.Errorf("raw capture current stopped ownership changed")
	}
	count, err := countVMSourceCaptureStep(cc.ctx, tx, source.Candidate, capture.OperationID)
	if err != nil || count != 1 {
		return fmt.Errorf("raw capture responsibility missing: %v", err)
	}
	projection, err := operation.NewInTx(tx).LoadProjectionSource(cc.ctx, step.OperationID)
	if err != nil {
		return err
	}
	result := projection.Result
	if operation.IsTerminal(projection.Status) || projection.ScopeKind != "tenant" || projection.ScopeID != source.Input.TenantID || !projection.Request.Equal(step.Input.Request.operationRequest()) || result.SandboxID != source.Input.SandboxID || result.VMID != source.Candidate || result.SnapshotID != capture.Input.Snapshot.ID {
		return fmt.Errorf("raw capture operation authority changed")
	}
	return nil
}

func (cc *CaptureCleanup) checkCaptureRaw(step CaptureCleanupStep) error {
	cc.storeWriteMu.Lock()
	defer cc.storeWriteMu.Unlock()
	tx, err := cc.store.Database.BeginTx(cc.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	return cc.captureRawProof(tx, step)
}

func (cc *CaptureCleanup) captureRawReceipt(step *CaptureCleanupStep) (loom.DeletionIntent, error) {
	var intent loom.DeletionIntent
	capture := step.Input.Capture
	raw := capture.State.Boundary.Path
	intent, err := store.LoadDeletionReceipt(cc.ctx, cc.store.Database, step.OperationID, "capture_cleanup", raw)

	if err == nil {
		if step.Phase != "deleting" {
			return intent, fmt.Errorf("raw capture receipt outside deletion phase")
		}
		return intent, loom.VerifyPublishedCaptureRawDeletion(intent, raw, capture.State.Boundary)
	}
	if !errors.Is(err, sql.ErrNoRows) || step.Phase != "admitted" {
		return intent, fmt.Errorf("raw capture durable receipt missing: %w", err)
	}
	intent, err = loom.InspectPublishedCaptureRawDeletion(cc.ctx, cc.store.Directory, loom.CaptureRawDeletionTarget{
		Resource:    capture.Input.Source.Input.Resource,
		OperationID: capture.OperationID,
		Boundary:    capture.State.Boundary,
		Digests:     capture.State.Files,
	})
	if err != nil {
		return intent, err
	}
	cc.storeWriteMu.Lock()
	defer cc.storeWriteMu.Unlock()
	tx, err := cc.store.Database.BeginTx(cc.ctx, nil)
	if err != nil {
		return intent, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err = cc.captureRawProof(tx, *step); err != nil {
		return intent, err
	}

	if err = store.RecordDeletionReceipt(cc.ctx, tx, step.OperationID, "capture_cleanup", intent); err != nil {
		return intent, err
	}
	if err = operation.AdvancePhase(cc.ctx, tx, operation.PhaseChange{
		OperationID:    step.OperationID,
		StepKey:        "capture_cleanup",
		InputHash:      step.Hash,
		PreviousStatus: "pending",
		PreviousPhase:  step.Phase,
		NextStatus:     "running",
		NextPhase:      "deleting",
	}); err != nil {
		return intent, err
	}
	if err = tx.Commit(); err != nil {
		return intent, err
	}
	step.Phase = "deleting"
	step.Status = "running"
	return intent, cc.fault("capture_cleanup_receipt")
}

func (cc *CaptureCleanup) runCaptureCleanup(step CaptureCleanupStep) error {
	if operation.IsTerminal(step.Status) {
		return nil
	}
	if err := cc.checkCaptureRaw(step); err != nil {
		return err
	}
	source := step.Input.Capture.Input.Source
	if err := cc.inspectStoppedGenerations([]ResourceStep{
		source,
	}); err != nil {
		return err
	}
	intent, err := cc.captureRawReceipt(&step)
	if err != nil {
		return err
	}
	paths, err := loom.ResumeDeletion(cc.ctx, cc.store.Directory, intent)
	if err != nil {
		return err
	}
	if err = loom.CheckLocalReaders(paths); err != nil {
		return err
	}
	if err = loom.CheckLocalReaderIdentities(intent); err != nil {
		return err
	}
	if err = cc.checkCaptureRaw(step); err != nil {
		return err
	}
	for _, path := range paths {
		if err = loom.RemoveDeletionFile(cc.ctx, cc.store.Directory, intent, path); err != nil {
			return err
		}
		if err = cc.fault("capture_cleanup_unlinked"); err != nil {
			return err
		}
	}
	if err = loom.RemoveDeletionDirectories(cc.ctx, cc.store.Directory, intent); err != nil {
		return err
	}
	if err = loom.CheckLocalReaderIdentities(intent); err != nil {
		return err
	}
	if err = cc.fault("capture_cleanup_files_removed"); err != nil {
		return err
	}
	if err = cc.inspectStoppedGenerations([]ResourceStep{
		source,
	}); err != nil {
		return err
	}
	return cc.completeCaptureRaw(step, intent)
}

func (cc *CaptureCleanup) completeCaptureRaw(step CaptureCleanupStep, intent loom.DeletionIntent) error {
	cc.storeWriteMu.Lock()
	defer cc.storeWriteMu.Unlock()
	tx, err := cc.store.Database.BeginTx(cc.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err = cc.captureRawProof(tx, step); err != nil {
		return err
	}
	capture := step.Input.Capture
	source := capture.Input.Source
	operations := operation.NewInTx(tx)
	if err = store.RequireOne(dbgen.New(tx).CompleteTransferredCleanup(cc.ctx, dbgen.CompleteTransferredCleanupParams{
		ID:          "capture:" + capture.OperationID,
		OperationID: capture.OperationID,
	})); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).CompletePendingCleanup(cc.ctx, dbgen.CompletePendingCleanupParams{
		ID:          "raw:" + step.OperationID,
		OperationID: step.OperationID,
	})); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).ReleaseStoppedOwnership(cc.ctx, dbgen.ReleaseStoppedOwnershipParams{
		ID:              source.Candidate,
		CurrentInstance: source.State.Witness,
		OperationID: sql.NullString{
			String: step.OperationID,
			Valid:  true,
		},
	})); err != nil {
		return err
	}
	if err = store.RetireDeletionReceipt(cc.ctx, tx, step.OperationID, "capture_cleanup", intent); err != nil {
		return err
	}
	if err = operation.AdvancePhase(cc.ctx, tx, operation.PhaseChange{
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
	if err = operations.MarkSucceeded(cc.ctx, step.OperationID); err != nil {
		return err
	}
	if err = cc.fault("capture_cleanup_completion_before_commit"); err != nil {
		return err
	}
	return tx.Commit()
}
