package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (sd *SnapshotDeletion) snapshotDeleteProof(ctx context.Context, tx *sql.Tx, step SnapshotDeleteStep, admitting bool) ([]ResourceStep, error) {
	var record SnapshotRecord
	source := step.Input.Source
	snapshot := source.Snapshot
	request := step.Input.Request
	if request.TenantID != snapshot.TenantID || request.SnapshotID != snapshot.ID {
		return nil, fmt.Errorf("snapshot delete owner changed")
	}
	capture, err := LoadCapture(ctx, tx, source.CaptureOperation)
	if err != nil {
		return nil, err
	}
	if err = sd.proofs.ValidateSnapshotPublication(source, request.TenantID, capture); err != nil {
		return nil, err
	}
	deleting, holderKind, holderID, cleanupStatus := 1, "cleanup", step.OperationID+":snapshot_delete", "pending"
	if admitting {
		deleting = 0
		holderKind = "active_use"
		holderID = "checkpoint:" + snapshot.ID
	}
	var witnessHash string
	row, err := dbgen.New(tx).GetPublishedBody(ctx, dbgen.GetPublishedBodyParams{
		ID:         snapshot.ID,
		SourceVmID: snapshot.SourceVM,
		Deleting:   int64(deleting),
	})
	if err != nil {
		return nil, err
	}
	if row.Published != 0 {
		return nil, fmt.Errorf("%w: snapshot is publicly referenceable", errs.ErrConflict)
	}
	if record, err = snapshotRecord(ctx, tx, row); err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(record, snapshot) {
		return nil, fmt.Errorf("snapshot delete catalog changed")
	}
	publishedRecordHash, err := dbgen.New(tx).GetSnapshotRecordHash(ctx, dbgen.GetSnapshotRecordHashParams{
		ID:                 snapshot.ID,
		TenantID:           snapshot.TenantID,
		CaptureOperationID: capture.OperationID,
	})
	if err != nil {
		return nil, err
	}
	if publishedRecordHash != workflow.Digest(workflow.Encode(snapshot)) {
		return nil, fmt.Errorf("snapshot publication changed")
	}
	operations := workflow.NewRepositoryInTx(tx)
	if witnessHash, err = dbgen.New(tx).CleanupBody(ctx, dbgen.CleanupBodyParams{
		ID:           "capture:" + capture.OperationID,
		OperationID:  capture.OperationID,
		ResourceKind: "capture",
		ResourceID:   snapshot.SourceVM,
		Status:       "done",
	}); err != nil {
		return nil, fmt.Errorf("snapshot raw capture cleanup not retired: %w", err)
	}
	if witnessHash != capture.Hash {
		return nil, fmt.Errorf("snapshot raw cleanup history changed")
	}
	backings, err := sd.proofs.Backings(ctx, tx, source)
	if err != nil {
		return nil, err
	}
	if count, err := CountSnapshotHostCharge(ctx, tx, snapshot.ID, (2*snapshot.Manifest.Config.Shape.MemoryMiB+snapshot.Manifest.Config.Shape.DiskMiB+224)<<20); err != nil || count != 1 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	if !admitting {
		parent, err := operations.LoadProjectionSource(ctx, step.OperationID)
		if err != nil {
			return nil, err
		}
		result := parent.Result
		if !parent.Request.Equal(request.operationRequest()) ||
			workflow.IsTerminal(parent.Status) ||
			parent.ScopeKind != "tenant" ||
			parent.ScopeID != request.TenantID ||
			result.SnapshotID != snapshot.ID {
			return nil, fmt.Errorf("snapshot delete parent identity changed")
		}
	}
	if count, err := tenant.CountCost(ctx, tx, "snapshot", snapshot.ID); err != nil || count != 1 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	if count, err := tenant.CountMatchingCost(ctx, tx, tenant.Cost{
		CostIdentity: tenant.CostIdentity{
			TenantID:        snapshot.TenantID,
			Kind:            "snapshot",
			Key:             snapshot.ID,
			SourceOperation: capture.OperationID,
		},
		StorageMiB: snapshot.Manifest.Config.Shape.DiskMiB + snapshot.Manifest.Config.Shape.MemoryMiB,
	}); err != nil || count != 1 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	if count, err := CountSnapshotCostHolders(ctx, tx, snapshot.ID); err != nil || count != int64(len(backings)+1) {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	if count, err := CountSnapshotCostHolder(ctx, tx, snapshot.ID, CostHolder{
		Kind: holderKind,
		ID:   holderID,
	}); err != nil || count != 1 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	// The publication row retains the snapshot until admission moves that
	// responsibility to the deletion step; exactly one of them answers here.
	publicationHolder, err := countSnapshotPublicationHolder(ctx, tx, snapshot.ID)
	if err != nil {
		return nil, err
	}
	deletionHolder, err := countSnapshotDeletionHolder(ctx, tx, snapshot.ID)
	if err != nil {
		return nil, err
	}
	if publicationHolder+deletionHolder != 1 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %d publication and %d deletion holders", publicationHolder, deletionHolder)
	}
	if count, err := countSnapshotHolders(ctx, tx, snapshot.ID); err != nil || count != int64(len(backings)+1) {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	if count, err := countSnapshotImageHolder(ctx, tx, snapshot.ID, snapshot.Manifest.Config.Image); err != nil || count != 1 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	if !admitting {
		if count, err := dbgen.New(tx).MatchingCleanupCount(ctx, dbgen.MatchingCleanupCountParams{
			ID:           "snapshot_delete:" + step.OperationID,
			OperationID:  step.OperationID,
			ResourceKind: "snapshot",
			ResourceID:   snapshot.ID,
			Status:       cleanupStatus,
			WitnessHash:  step.Hash,
		}); err != nil || count != 1 {
			return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
		}
	}
	count, err := sd.externalUsers(ctx, tx, snapshot.TenantID, snapshot.ID)
	if err != nil || count != 0 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	count, err = CountCaptureOwnerInTx(ctx, tx, snapshot.ID, snapshot.TenantID, capture.OperationID)

	if err != nil || count != 1 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	count, err = CountSnapshotSourceLeases(ctx, tx, snapshot.ID)
	if err != nil || count != 0 {
		return nil, fmt.Errorf("snapshot deletion responsibility changed: %v", err)
	}
	return backings, nil
}

func snapshotRawPath(source SnapshotSource) string {
	return filepath.Join(filepath.Dir(filepath.Dir(source.Snapshot.Dir)), "vms", source.Snapshot.SourceVM, "capture", source.CaptureOperation)
}

func (sd *SnapshotDeletion) checkSnapshotDelete(step SnapshotDeleteStep) error {
	_, err := store.WithReadTx(sd.ctx, sd.store.Database, func(tx *sql.Tx) (struct{}, error) {
		current, err := LoadSnapshotDelete(sd.ctx, tx, step.OperationID)
		if err != nil {
			return struct{}{}, err
		}
		if !reflect.DeepEqual(current, step) {
			return struct{}{}, fmt.Errorf("snapshot delete current intent changed")
		}
		_, err = sd.snapshotDeleteProof(sd.ctx, tx, step, false)
		return struct{}{}, err
	})
	return err
}

func (sd *SnapshotDeletion) snapshotDeleteReceipt(step *SnapshotDeleteStep) (fsutil.DeletionIntent, error) {
	var intent fsutil.DeletionIntent
	source := step.Input.Source
	intent, err := store.LoadDeletionReceipt(sd.ctx, sd.store.Database, step.OperationID, "snapshot_delete", source.Snapshot.Dir)

	if err == nil {
		if step.Phase != "deleting" && step.Phase != "files_removed" {
			return intent, fmt.Errorf("snapshot deletion receipt outside phase")
		}
		return intent, storage.VerifySnapshotDeletion(intent, source.Snapshot.Dir, source.SnapshotDirIdentity)
	}
	if !errors.Is(err, sql.ErrNoRows) || step.Phase != "admitted" {
		return intent, fmt.Errorf("snapshot deletion receipt unavailable: %w", err)
	}
	intent, err = storage.InspectSnapshotDeletion(sd.ctx, sd.store.Directory, storage.SnapshotDeletionTarget{
		ID:                  source.Snapshot.ID,
		SnapshotDirIdentity: source.SnapshotDirIdentity,
		Files:               source.Snapshot.Manifest.Files,
	})
	if err != nil {
		return intent, err
	}
	if err = store.WithWriteTx(sd.ctx, sd.store.Database, func(tx *sql.Tx) error {
		current, err := LoadSnapshotDelete(sd.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, *step) {
			return fmt.Errorf("snapshot deletion receipt intent changed")
		}
		backings, err := sd.snapshotDeleteProof(sd.ctx, tx, *step, false)
		if err != nil {
			return err
		}
		for _, backing := range backings {
			if backing.State.Materials == nil || backing.State.Materials.Files["memory-ranges"].Identity != intent.Nodes["ch/memory-ranges"] {
				return fmt.Errorf("snapshot retained memory differs from published inode")
			}
		}
		if err = store.RecordDeletionReceipt(sd.ctx, tx, step.OperationID, "snapshot_delete", intent); err != nil {
			return err
		}
		return workflow.AdvancePhase(sd.ctx, tx, workflow.PhaseChange{
			OperationID:    step.OperationID,
			StepKey:        "snapshot_delete",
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
	return intent, sd.fault("snapshot_delete_receipt")
}

func (sd *SnapshotDeletion) runSnapshotDelete(step SnapshotDeleteStep) error {
	if workflow.IsTerminal(step.Status) {
		return nil
	}
	if err := sd.checkSnapshotDelete(step); err != nil {
		return err
	}
	if err := storage.VerifyPathAbsence(snapshotRawPath(step.Input.Source)); err != nil {
		return fmt.Errorf("snapshot raw cleanup absence unconfirmed: %w", err)
	}
	intent, err := sd.snapshotDeleteReceipt(&step)
	if err != nil {
		return err
	}
	if step.Phase == "deleting" {
		paths, err := storage.ResumeDeletion(sd.ctx, sd.store.Directory, intent)
		if err != nil {
			return err
		}
		if err = storage.CheckLocalReaders(paths); err != nil {
			return err
		}
		if err = sd.checkSnapshotDelete(step); err != nil {
			return err
		}
		for _, path := range paths {
			if err = storage.RemoveDeletionFile(sd.ctx, sd.store.Directory, intent, path); err != nil {
				return err
			}
			if err = sd.fault("snapshot_delete_unlinked"); err != nil {
				return err
			}
		}
		if err = storage.RemoveDeletionDirectories(sd.ctx, sd.store.Directory, intent); err != nil {
			return err
		}
		if err = sd.fault("snapshot_delete_directory_removed"); err != nil {
			return err
		}
		if err = sd.markSnapshotRemoved(&step); err != nil {
			return err
		}
	}
	if step.Phase != "files_removed" {
		return fmt.Errorf("snapshot deletion phase unsupported")
	}
	if err = storage.VerifyDeletionAbsence(intent); err != nil {
		return fmt.Errorf("snapshot deletion physical absence unconfirmed: %w", err)
	}
	return sd.completeSnapshotDelete(step)
}

func (sd *SnapshotDeletion) markSnapshotRemoved(step *SnapshotDeleteStep) error {
	if err := store.WithWriteTx(sd.ctx, sd.store.Database, func(tx *sql.Tx) error {
		if _, err := sd.snapshotDeleteProof(sd.ctx, tx, *step, false); err != nil {
			return err
		}
		return workflow.AdvancePhase(sd.ctx, tx, workflow.PhaseChange{
			OperationID:    step.OperationID,
			StepKey:        "snapshot_delete",
			InputHash:      step.Hash,
			PreviousStatus: "running",
			PreviousPhase:  step.Phase,
			NextStatus:     "running",
			NextPhase:      "files_removed",
		})
	}); err != nil {
		return err
	}
	step.Phase = "files_removed"
	return sd.fault("snapshot_delete_files_removed")
}

func (sd *SnapshotDeletion) completeSnapshotDelete(step SnapshotDeleteStep) error {
	if err := store.WithWriteTx(sd.ctx, sd.store.Database, func(tx *sql.Tx) error {
		current, err := LoadSnapshotDelete(sd.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, step) || step.Phase != "files_removed" {
			return fmt.Errorf("snapshot deletion completion changed")
		}
		if _, err = sd.snapshotDeleteProof(sd.ctx, tx, step, false); err != nil {
			return err
		}
		publication := step.Input.Source.Snapshot
		body := workflow.Encode(publication)

		operations := workflow.NewRepositoryInTx(tx)
		publicationCount, err := dbgen.New(tx).CountSnapshotRecordProof(sd.ctx, dbgen.CountSnapshotRecordProofParams{
			ID:                 publication.ID,
			TenantID:           publication.TenantID,
			CaptureOperationID: publication.OperationID,
			RecordHash:         workflow.Digest(body),
		})
		if err != nil || publicationCount != 1 {
			return fmt.Errorf("snapshot publication retired before its deletion: %v", err)
		}
		// The guarded delete below retires the row that owns the capture peak, so no
		// second ledger write is needed for the handoff.
		if err = store.RequireOne(dbgen.New(tx).DeleteSnapshot(sd.ctx, dbgen.DeleteSnapshotParams{
			ID:                 publication.ID,
			CaptureOperationID: publication.OperationID,
			TenantID:           publication.TenantID,
			SourceVmID:         publication.SourceVM,
			SourceInstance:     publication.SourceInstance,
			Directory:          publication.Dir,
			ManifestHash:       manifestHash(publication.Manifest),
		})); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).RetainCleanup(sd.ctx, dbgen.RetainCleanupParams{
			ID:          "snapshot_delete:" + step.OperationID,
			OperationID: step.OperationID,
		})); err != nil {
			return err
		}
		if err = workflow.AdvancePhase(sd.ctx, tx, workflow.PhaseChange{
			OperationID:    step.OperationID,
			StepKey:        "snapshot_delete",
			InputHash:      step.Hash,
			PreviousStatus: "running",
			PreviousPhase:  step.Phase,
			NextStatus:     "succeeded",
			NextPhase:      "complete",
		}); err != nil {
			return err
		}
		if err = operations.MarkSucceeded(sd.ctx, step.OperationID); err != nil {
			return err
		}
		if err = retireDeletedSnapshot(sd.ctx, tx, step.Input.Source, sd.proofs); err != nil {
			return err
		}
		return sd.fault("snapshot_delete_completion_before_commit")
	}); err != nil {
		return err
	}
	return sd.fault("snapshot_delete_completed")
}

// retireDeletedSnapshot runs only after a durable catalog deletion or a backing
// retirement. Retained fees need an independent physical receipt, never an absent
// catalog alone. Legacy private fixtures without that receipt remain charged.
func retireDeletedSnapshot(ctx context.Context, tx *sql.Tx, source SnapshotSource, history SnapshotProofs) error {
	operations := workflow.NewRepositoryInTx(tx)
	cleanup, err := dbgen.New(tx).GetRetainedCleanup(ctx, dbgen.GetRetainedCleanupParams{
		ResourceKind: "snapshot",
		ResourceID:   source.Snapshot.ID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	step, err := LoadSnapshotDelete(ctx, tx, cleanup.OperationID)
	if err != nil {
		return err
	}
	if step.Status != "succeeded" || step.Phase != "complete" || step.Hash != cleanup.WitnessHash || !reflect.DeepEqual(step.Input.Source, source) {
		return fmt.Errorf("snapshot fee retirement lacks completed deletion")
	}
	publication := source.Snapshot
	parent, err := operations.LoadProjectionSource(ctx, cleanup.OperationID)
	if err != nil {
		return err
	}
	result := parent.Result
	if !parent.Request.Equal(step.Input.Request.operationRequest()) || parent.Status != "succeeded" || parent.ScopeKind != "tenant" || parent.ScopeID != publication.TenantID || result.SnapshotID != publication.ID {
		return fmt.Errorf("snapshot retained deletion parent changed")
	}
	refs, err := countSnapshotHolders(ctx, tx, publication.ID)
	if err != nil {
		return err
	}
	cost := tenant.CostIdentity{
		TenantID:        publication.TenantID,
		Kind:            "snapshot",
		Key:             publication.ID,
		SourceOperation: source.CaptureOperation,
	}
	fees, err := CountSnapshotCostHolders(ctx, tx, publication.ID)
	if err != nil {
		return err
	}
	if refs != 0 || fees != 0 {
		return nil
	}
	capture, err := LoadCapture(ctx, tx, source.CaptureOperation)
	if err != nil {
		return err
	}
	if err = history.ValidateSnapshotPublication(source, publication.TenantID, capture); err != nil {
		return err
	}
	if err = storage.VerifyPathAbsence(snapshotRawPath(source)); err != nil {
		return fmt.Errorf("snapshot fee retirement physical absence unconfirmed: %w", err)
	}
	intent, err := store.LoadDeletionReceiptInTx(ctx, tx, cleanup.OperationID, "snapshot_delete", publication.Dir)
	if err != nil {
		return err
	}
	if err = storage.VerifySnapshotDeletion(intent, publication.Dir, source.SnapshotDirIdentity); err != nil {
		return err
	}
	if err = storage.VerifyDeletionAbsence(intent); err != nil {
		return fmt.Errorf("snapshot fee retirement physical absence unconfirmed: %w", err)
	}
	if err = storage.CheckLocalReaderIdentities(intent); err != nil {
		return err
	}
	count, err := dbgen.New(tx).CountSnapshotPublication(ctx, publication.ID)

	if err != nil || count != 0 {
		return fmt.Errorf("snapshot retained retirement proof changed: %v", err)
	}
	// The capture peak lives on the snapshot row itself, so the live-publication
	// checks in this function are also the complete charge proof; there is no
	// second ledger row to release.
	count, err = dbgen.New(tx).CountCompletedCleanup(ctx, dbgen.CountCompletedCleanupParams{
		ID:          "capture:" + source.CaptureOperation,
		OperationID: source.CaptureOperation,
		WitnessHash: capture.Hash,
	})

	if err != nil || count != 1 {
		return fmt.Errorf("snapshot retained retirement proof changed: %v", err)
	}
	count, err = tenant.CountCost(ctx, tx, "snapshot", publication.ID)
	if err != nil || count != 1 {
		return fmt.Errorf("snapshot retained retirement proof changed: %v", err)
	}
	count, err = tenant.CountMatchingCost(ctx, tx, tenant.Cost{
		CostIdentity: cost,
		StorageMiB:   publication.Manifest.Config.Shape.DiskMiB + publication.Manifest.Config.Shape.MemoryMiB,
	})
	if err != nil || count != 1 {
		return fmt.Errorf("snapshot retained retirement proof changed: %v", err)
	}
	count, err = dbgen.New(tx).CountSnapshot(ctx, publication.ID)

	if err != nil || count != 0 {
		return fmt.Errorf("snapshot retained retirement proof changed: %v", err)
	}
	count, err = CountSnapshotSourceLeases(ctx, tx, publication.ID)
	if err != nil || count != 0 {
		return fmt.Errorf("snapshot retained retirement proof changed: %v", err)
	}
	count, err = CountCaptureOwnerInTx(ctx, tx, publication.ID, publication.TenantID, source.CaptureOperation)

	if err != nil || count != 1 {
		return fmt.Errorf("snapshot retained retirement proof changed: %v", err)
	}
	if err = tenant.RetireCost(ctx, tx, cost); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).RetireDeletionReceipt(ctx, dbgen.RetireDeletionReceiptParams{
		Path:        publication.Dir,
		OperationID: cleanup.OperationID,
		StepKey:     "snapshot_delete",
	})); err != nil {
		return err
	}
	return store.RequireOne(dbgen.New(tx).CompleteRetainedCleanup(ctx, dbgen.CompleteRetainedCleanupParams{
		ID:          "snapshot_delete:" + cleanup.OperationID,
		OperationID: cleanup.OperationID,
	}))
}
