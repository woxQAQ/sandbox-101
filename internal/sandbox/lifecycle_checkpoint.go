package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// Checkpoint is a tenant-referenceable published snapshot. Its identity is
// the snapshot identity: fork, claim and warm supply address it by
// snapshot_id, and unpublishing retires the public entry.
type Checkpoint struct {
	ID         string `json:"id"`
	TenantID   string `json:"tenant_id"`
	SandboxID  string `json:"sandbox_id"`
	SnapshotID string `json:"snapshot_id"`
	// Image is the image digest the source sandbox was born from.
	Image     string      `json:"image"`
	Shape     types.Shape `json:"shape"`
	CreatedAt time.Time   `json:"created_at"`
}

func (checkpoint Checkpoint) Public() types.Checkpoint {
	return types.Checkpoint{
		ID:         checkpoint.SnapshotID,
		TenantID:   checkpoint.TenantID,
		SandboxID:  checkpoint.SandboxID,
		SnapshotID: checkpoint.SnapshotID,
		Shape:      checkpoint.Shape,
		CreatedAt:  checkpoint.CreatedAt,
	}
}

// publishCheckpoint flips a captured snapshot to its public entry. Capture
// custody references (snapshot, image and cost) already exist from the
// capture workflow; publication only changes referenceability.
func publishCheckpoint(ctx context.Context, query store.DBTX, checkpoint Checkpoint) error {
	return machine.PublishSnapshot(ctx, query, checkpoint.TenantID, checkpoint.SnapshotID)
}

// unpublishCheckpoint retires the public entry; the sleep snapshot keeps
// waking and physical deletion still follows the existing user proofs.
func unpublishCheckpoint(ctx context.Context, query store.DBTX, checkpoint Checkpoint) error {
	return machine.UnpublishSnapshot(ctx, query, checkpoint.TenantID, checkpoint.SnapshotID)
}

// loadPublicSnapshot resolves one tenant's published snapshot identity from
// the snapshots publication row plus its original capture.
func loadPublicSnapshot(ctx context.Context, query store.TransactionalDB, tenant, snapshotID string) (Checkpoint, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (Checkpoint, error) {
		return loadPublicSnapshotInTx(ctx, tx, tenant, snapshotID)
	})
}

// loadPublicSnapshotInTx is the transaction-bound variant.
func loadPublicSnapshotInTx(ctx context.Context, tx *sql.Tx, tenant, snapshotID string) (Checkpoint, error) {
	published, captureOperation, err := machine.TenantPublication(ctx, tx, tenant, snapshotID)
	if err != nil {
		return Checkpoint{}, err
	}
	if !published {
		return Checkpoint{}, sql.ErrNoRows
	}
	return checkpointForCapture(ctx, tx, tenant, snapshotID, captureOperation)
}

type checkpointRestoreSource struct {
	Checkpoint Checkpoint
	Source     machine.SnapshotSource
}

func loadCheckpointRestoreSource(ctx context.Context, db store.TransactionalDB, proofs machine.SnapshotProofs, tenantID, snapshotID string) (checkpointRestoreSource, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (checkpointRestoreSource, error) {
		return loadCheckpointRestoreSourceInTx(ctx, tx, proofs, tenantID, snapshotID)
	})
}

// Resolve the checkpoint and its restore proof from the same published capture.
func loadCheckpointRestoreSourceInTx(ctx context.Context, tx *sql.Tx, proofs machine.SnapshotProofs, tenantID, snapshotID string) (checkpointRestoreSource, error) {
	source, err := proofs.LoadPublishedRestoreSourceInTx(ctx, tx, tenantID, snapshotID)
	if err != nil {
		return checkpointRestoreSource{}, err
	}
	checkpoint, err := checkpointForCapture(ctx, tx, tenantID, snapshotID, source.CaptureOperation)
	if err != nil {
		return checkpointRestoreSource{}, err
	}
	return checkpointRestoreSource{
		Checkpoint: checkpoint,
		Source:     source,
	}, nil
}

func checkpointForCapture(ctx context.Context, tx *sql.Tx, tenant, snapshotID, captureOperation string) (Checkpoint, error) {
	capture, err := machine.LoadCaptureInTx(ctx, tx, captureOperation)
	if err != nil {
		return Checkpoint{}, err
	}
	created, _, err := workflow.NewInTx(tx).Times(ctx, captureOperation)
	if err != nil {
		return Checkpoint{}, err
	}
	var owner SandboxRecord
	if err = json.Unmarshal(capture.Input.Owner, &owner); err != nil {
		return Checkpoint{}, fmt.Errorf("%w: invalid capture owner: %v", errs.ErrManualRecovery, err)
	}
	return Checkpoint{
		ID:         snapshotID,
		TenantID:   tenant,
		SnapshotID: snapshotID,
		SandboxID:  owner.ID,
		Image:      owner.Birth.Image,
		Shape:      capture.Input.Source.Input.Resource.Config.Shape,
		CreatedAt:  created,
	}, nil
}

// listPublicSnapshots enumerates the tenant's published snapshots.
func listPublicSnapshots(ctx context.Context, query store.TransactionalDB, tenant string) ([]Checkpoint, error) {
	ids, err := machine.ListPublishedSnapshots(ctx, query, tenant)
	if err != nil {
		return nil, err
	}
	out := make([]Checkpoint, 0, len(ids))
	for _, id := range ids {
		checkpoint, err := loadPublicSnapshot(ctx, query, tenant, id)
		if err != nil {
			return nil, err
		}
		out = append(out, checkpoint)
	}
	return out, nil
}

func (l *Lifecycle) AdmitCheckpointDelete(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error) {
	var empty workflow.State
	if principal.TenantID == "" || principal.SandboxID != "" || key == "" || len(key) > 256 || command.Action != "checkpoint_delete" || command.CheckpointID == "" {
		return empty, fmt.Errorf("%w: checkpoint deletion requires tenant authority, checkpoint and key", errs.ErrInvalid)
	}
	unlock := l.tenantIdempotencyLocks.Lock(principal.TenantID, key)
	defer unlock()
	if cached, found, err := l.resumeIfAccepted(ctx, principal, key, command); found || err != nil {
		return cached, err
	}
	checkpoint, err := loadPublicSnapshot(ctx, l.store.Database, principal.TenantID, command.CheckpointID)
	if err != nil {
		return empty, errs.ErrNotFound
	}
	var record workflow.State
	if err = store.WithWriteTxIf(ctx, l.store.Database, l.admissionGate.Check, func(tx *sql.Tx) error {
		publication, err := l.proofs.Snapshots().LoadPublishedForDeleteInTx(ctx, tx, checkpoint.TenantID, checkpoint.SnapshotID)
		if err != nil {
			return err
		}
		record = workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    key,
			Status: "succeeded",
			Result: workflow.Result{
				CheckpointID: checkpoint.ID,
				SnapshotID:   checkpoint.SnapshotID,
				SandboxID:    checkpoint.SandboxID,
			},
		}
		frozen := workflow.CommandRequest(workflow.SanitizedCommand(command))
		input := workflow.Encode(struct {
			Checkpoint  Checkpoint
			Publication machine.SnapshotSource
		}{checkpoint, publication})
		operations := workflow.NewInTx(tx)
		if err = operations.RecordAdmission(ctx, workflow.Admission{
			ID:         record.ID,
			ScopeKind:  "tenant",
			ScopeID:    principal.TenantID,
			Key:        key,
			CallerRole: workflow.CallerRole(principal),
			Request:    frozen,
			Result:     record.Result,
		}); err != nil {
			return err
		}
		if err = workflow.InsertPhaseStep(ctx, tx, workflow.PhaseIntent{
			OperationID:         record.ID,
			StepKey:             "checkpoint_delete",
			Action:              "checkpoint_delete",
			Input:               input,
			CandidateResourceID: checkpoint.SnapshotID,
			ExpectedInstance:    "",
			Status:              "succeeded",
			Phase:               "complete",
		}); err != nil {
			return err
		}
		if err = unpublishCheckpoint(ctx, tx, checkpoint); err != nil {
			return err
		}
		// Physical deletion still follows the existing user and inode proofs;
		// the collector owns it after the public entry retired.
		if err = store.RequireOne(dbgen.New(tx).InsertCleanupIntent(ctx, dbgen.InsertCleanupIntentParams{
			ID:           "checkpoint:" + record.ID,
			OperationID:  record.ID,
			ResourceKind: "snapshot",
			ResourceID:   checkpoint.SnapshotID,
			StepKey:      "checkpoint_delete",
			WitnessHash:  workflow.Digest(workflow.Encode(publication)),
		})); err != nil {
			return err
		}
		if err = l.fault("checkpoint_delete_before_commit"); err != nil {
			return err
		}
		return l.finalizer.Apply(ctx, tx, workflow.SucceedWithResult(record.ID, record.Result))
	}); err != nil {
		return empty, err
	}
	return record, nil
}

// A paused checkpoint adds a binding to the proven sleep publication. It does
// not launch, capture or renew the source and cannot infer a missing pause receipt.
func (l *Lifecycle) admitPausedCheckpoint(ctx context.Context, principal auth.Principal, parent workflow.State, input LifecycleInput) (workflow.State, error) {
	var empty workflow.State
	if err := store.WithWriteTxIf(ctx, l.store.Database, l.admissionGate.Check, func(tx *sql.Tx) error {
		current, err := LoadSandbox(ctx, tx, input.Sandbox.ID, input.OwnerTenantID)
		if err != nil {
			return err
		}
		settings, err := loadSettingsInTx(ctx, tx, current.ID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, input.Sandbox) || !reflect.DeepEqual(settings, input.Settings) || current.State != "paused" || current.VMID != "" || current.Instance != "" {
			return fmt.Errorf("%w: paused checkpoint source changed", errs.ErrConflict)
		}
		if _, err = LifecycleFence(ctx, tx, current.ID); err == nil {
			return fmt.Errorf("%w: paused checkpoint source is fenced", errs.ErrConflict)
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		source, err := machine.LoadResourceStepInTx(ctx, tx, input.Source.OperationID)
		if err != nil {
			return err
		}
		if source.Hash != input.Source.InputHash || source.State.Witness != input.SourceInstance {
			return fmt.Errorf("%w: paused checkpoint original generation changed", errs.ErrManualRecovery)
		}
		proof, err := pausedReceipt(ctx, tx, current, source)
		if err != nil {
			return err
		}
		input.PauseOperation = proof
		snapshot, err := l.proofs.Snapshots().LoadSnapshotSourceForRestoreInTx(ctx, tx, input.OwnerTenantID, current.SnapshotID)
		if err != nil {
			return err
		}
		cp := Checkpoint{
			ID:         current.SnapshotID,
			TenantID:   input.OwnerTenantID,
			SandboxID:  current.ID,
			Shape:      snapshot.Snapshot.Manifest.Config.Shape,
			SnapshotID: current.SnapshotID,
			CreatedAt:  time.Now().UTC(),
		}
		parent.Status = "succeeded"
		parent.Result.SnapshotID = cp.SnapshotID
		parent.Result.CheckpointID = cp.SnapshotID
		frozen := workflow.CommandRequest(input.Command)
		payload := workflow.Encode(input)
		operations := workflow.NewInTx(tx)
		if err = operations.RecordAdmission(ctx, workflow.Admission{
			ID:         parent.ID,
			ScopeKind:  "tenant",
			ScopeID:    input.RequestTenantID,
			Key:        parent.Key,
			CallerRole: workflow.CallerRole(principal),
			Request:    frozen,
			Result:     parent.Result,
		}); err != nil {
			return err
		}
		if err = workflow.InsertPhaseStep(ctx, tx, workflow.PhaseIntent{
			OperationID:         parent.ID,
			StepKey:             "lifecycle",
			Action:              "checkpoint",
			Input:               payload,
			CandidateResourceID: current.ID,
			ExpectedInstance:    "",
			Status:              "succeeded",
			Phase:               "complete",
			SnapshotID:          cp.SnapshotID,
		}); err != nil {
			return err
		}
		// The sleep snapshot already carries its capture proof; publication only
		// opens the public entry.
		if err = publishCheckpoint(ctx, tx, cp); err != nil {
			return err
		}
		if err = l.fault("paused_checkpoint_before_commit"); err != nil {
			return err
		}
		return l.finalizer.Apply(ctx, tx, workflow.SucceedWithResult(parent.ID, parent.Result))
	}); err != nil {
		return empty, err
	}
	return parent, nil
}

// LoadPublishedCheckpointForOperation projects one checkpoint operation's
// public snapshot view. A lifecycle checkpoint resolves its tenant from the
// frozen lifecycle step; forks reference the same published snapshot by id.
func LoadPublishedCheckpointForOperation(ctx context.Context, tx *sql.Tx, operationID, snapshotID string) (Checkpoint, error) {
	step, err := LoadLifecycleStep(ctx, tx, operationID)
	if err == nil && step.Input.OwnerTenantID != "" {
		id := step.State.SnapshotID
		if id == "" {
			id = step.Input.CheckpointID
		}
		if id != "" {
			return loadPublicSnapshotInTx(ctx, tx, step.Input.OwnerTenantID, id)
		}
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Checkpoint{}, err
	}
	if snapshotID == "" {
		return Checkpoint{}, fmt.Errorf("%w: checkpoint publication lacks its frozen identity", errs.ErrManualRecovery)
	}
	published, tenant, captureOperation, err := machine.SnapshotPublicationByID(ctx, tx, snapshotID)
	if err != nil {
		return Checkpoint{}, err
	}
	if !published {
		return Checkpoint{}, sql.ErrNoRows
	}
	return checkpointForCapture(ctx, tx, tenant, snapshotID, captureOperation)
}
