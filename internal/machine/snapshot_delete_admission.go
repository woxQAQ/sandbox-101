package machine

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (sd *SnapshotDeletion) AdmitSnapshotDelete(ctx context.Context, request SnapshotDeleteRequest) (workflow.State, error) {
	return sd.AdmitSnapshotDeleteIf(ctx, request, nil)
}

// AdmitSnapshotDeleteIf rechecks the caller's collection proof in the transaction
// that fences new readers. A replay uses the already admitted deletion intent.
func (sd *SnapshotDeletion) AdmitSnapshotDeleteIf(ctx context.Context, request SnapshotDeleteRequest, verify func(*sql.Tx, SnapshotSource) error) (workflow.State, error) {
	var empty workflow.State
	if request.TenantID == "" || request.Key == "" || len(request.Key) > 256 || !storage.ValidResourceID(request.SnapshotID, "snap-") {
		return empty, fmt.Errorf("%w: snapshot delete requires scoped snapshot and key", errs.ErrInvalid)
	}
	frozen := request.operationRequest()
	var accepted, conflictState workflow.State
	replayed := false
	err := store.WithWriteTxIf(ctx, sd.store.Database, func() error {
		if sd.store.ManualRecovery {
			return fmt.Errorf("%w: manual recovery mode does not authorize new effects", errs.ErrManualRecovery)
		}
		if sd.lifetime.Closing() {
			return fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
		}
		return nil
	}, func(tx *sql.Tx) error {
		if existing, found, err := workflow.NewInTx(tx).FindByIdempotencyKey(ctx, workflow.Scope{
			Kind: "tenant",
			ID:   request.TenantID,
		}, request.Key, frozen); found || err != nil {
			if err != nil {
				conflictState = existing
				return err
			}
			accepted = existing
			replayed = true
			return nil
		}
		source, err := sd.proofs.LoadCapturePublicationInTx(ctx, tx, request.TenantID, request.SnapshotID)
		if err != nil {
			return err
		}
		if verify != nil {
			if err = verify(tx, source); err != nil {
				return err
			}
		}
		state := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SnapshotID: request.SnapshotID,
			},
		}
		input := snapshotDeleteInput{
			Request: request,
			Source:  source,
		}
		payload := workflow.Encode(input)
		step := SnapshotDeleteStep{
			OperationID: state.ID,
			Hash:        workflow.Digest(payload),
			Status:      "pending",
			Phase:       "admitted",
			Input:       input,
		}
		if _, err = sd.snapshotDeleteProof(ctx, tx, step, true); err != nil {
			return err
		}
		operations := workflow.NewInTx(tx)
		if err = operations.RecordAdmission(ctx, workflow.Admission{
			ID:        state.ID,
			ScopeKind: "tenant",
			ScopeID:   request.TenantID,
			Key:       request.Key,
			Request:   frozen,
			Result:    state.Result,
		}); err != nil {
			return err
		}
		if err = workflow.InsertPhaseStep(ctx, tx, workflow.PhaseIntent{
			OperationID:         state.ID,
			StepKey:             "snapshot_delete",
			Action:              "snapshot_delete",
			Input:               payload,
			CandidateResourceID: request.SnapshotID,
			ExpectedInstance:    "",
			Status:              "pending",
			Phase:               step.Phase,
		}); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).MarkCaptureDeleting(ctx, dbgen.MarkCaptureDeletingParams{
			ID:                 request.SnapshotID,
			CaptureOperationID: source.CaptureOperation,
			TenantID:           source.Snapshot.TenantID,
			SourceVmID:         source.Snapshot.SourceVM,
			SourceInstance:     source.Snapshot.SourceInstance,
			Directory:          source.Snapshot.Dir,
			ManifestHash:       ManifestHash(source.Snapshot.Manifest),
		})); err != nil {
			return err
		}
		// The publication tombstone above and this step's cleanup registration are the
		// handoff: the snapshot charge belongs to the deletion step from here on.
		if err = store.RequireOne(dbgen.New(tx).InsertCleanupIntent(ctx, dbgen.InsertCleanupIntentParams{
			ID:           "snapshot_delete:" + state.ID,
			OperationID:  state.ID,
			ResourceKind: "snapshot",
			ResourceID:   request.SnapshotID,
			StepKey:      "snapshot_delete",
			WitnessHash:  workflow.Digest(payload),
		})); err != nil {
			return err
		}
		if _, err = sd.snapshotDeleteProof(ctx, tx, step, false); err != nil {
			return err
		}
		if err = sd.fault("snapshot_delete_admission_before_commit"); err != nil {
			return err
		}
		accepted = state
		return nil
	})
	if err != nil {
		return conflictState, err
	}
	if replayed {
		if !workflow.IsTerminal(accepted.Status) {
			sd.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	if err = sd.fault("snapshot_delete_admitted"); err != nil {
		return accepted, err
	}
	sd.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}
