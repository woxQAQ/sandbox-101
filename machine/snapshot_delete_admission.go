package machine

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

func (sd *SnapshotDeletion) AdmitSnapshotDelete(ctx context.Context, request SnapshotDeleteRequest) (operation.State, error) {
	return sd.AdmitSnapshotDeleteIf(ctx, request, nil)
}

// AdmitSnapshotDeleteIf rechecks the caller's collection proof in the transaction
// that fences new readers. A replay uses the already admitted deletion intent.
func (sd *SnapshotDeletion) AdmitSnapshotDeleteIf(ctx context.Context, request SnapshotDeleteRequest, verify func(*sql.Tx, SnapshotSource) error) (operation.State, error) {
	var empty operation.State
	if request.TenantID == "" || request.Key == "" || len(request.Key) > 256 || !loom.ValidResourceID(request.SnapshotID, "snap-") {
		return empty, fmt.Errorf("%w: snapshot delete requires scoped snapshot and key", errs.ErrInvalid)
	}
	frozen := request.operationRequest()
	var accepted, conflictState operation.State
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
		if existing, found, err := operation.NewInTx(tx).FindByIdempotencyKey(ctx, operation.Scope{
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
		state := operation.State{
			ID:     operation.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: operation.Result{
				SnapshotID: request.SnapshotID,
			},
		}
		input := snapshotDeleteInput{
			Request: request,
			Source:  source,
		}
		payload := operation.Encode(input)
		step := SnapshotDeleteStep{
			OperationID: state.ID,
			Hash:        operation.Digest(payload),
			Status:      "pending",
			Phase:       "admitted",
			Input:       input,
		}
		if _, err = sd.snapshotDeleteProof(ctx, tx, step, true); err != nil {
			return err
		}
		operations := operation.NewInTx(tx)
		if err = operations.RecordAdmission(ctx, operation.Admission{
			ID:        state.ID,
			ScopeKind: "tenant",
			ScopeID:   request.TenantID,
			Key:       request.Key,
			Request:   frozen,
			Result:    state.Result,
		}); err != nil {
			return err
		}
		if err = operation.InsertPhaseStep(ctx, tx, operation.PhaseIntent{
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
			ManifestHash:       manifestHash(source.Snapshot.Manifest),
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
			WitnessHash:  operation.Digest(payload),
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
		if !operation.IsTerminal(accepted.Status) {
			sd.dispatch(accepted.ID)
		}
		return accepted, nil
	}
	if err = sd.fault("snapshot_delete_admitted"); err != nil {
		return accepted, err
	}
	sd.dispatch(accepted.ID)
	return accepted, nil
}
