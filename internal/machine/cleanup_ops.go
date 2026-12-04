package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
)

func InsertCleanupIntent(ctx context.Context, tx *sql.Tx, cleanupID, resourceKind, resourceID, witnessHash, operationID, stepKey string) error {
	return store.RequireOne(dbgen.New(tx).InsertCleanupIntent(ctx, dbgen.InsertCleanupIntentParams{
		ID:           cleanupID,
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
		WitnessHash:  witnessHash,
		OperationID:  operationID,
		StepKey:      stepKey,
	}))
}

func InsertBlockedCleanup(ctx context.Context, tx *sql.Tx, cleanupID, resourceKind, resourceID, witnessHash, operationID, stepKey string) error {
	return store.RequireOne(dbgen.New(tx).InsertBlockedCleanup(ctx, dbgen.InsertBlockedCleanupParams{
		ID:           cleanupID,
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
		WitnessHash:  witnessHash,
		OperationID:  operationID,
		StepKey:      stepKey,
	}))
}

func TransferPendingCleanup(ctx context.Context, tx *sql.Tx, cleanupID, operationID string) error {
	return store.RequireOne(dbgen.New(tx).TransferPendingCleanup(ctx, dbgen.TransferPendingCleanupParams{
		ID:          cleanupID,
		OperationID: operationID,
	}))
}

func TransferPendingCleanupResource(ctx context.Context, tx *sql.Tx, cleanupID, operationID, resourceKind, resourceID string) error {
	return store.RequireOne(dbgen.New(tx).TransferPendingCleanupResource(ctx, dbgen.TransferPendingCleanupResourceParams{
		ID:           cleanupID,
		OperationID:  operationID,
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
	}))
}

func TransferBlockedCleanup(ctx context.Context, tx *sql.Tx, cleanupID, operationID string) error {
	return store.RequireOne(dbgen.New(tx).TransferBlockedCleanup(ctx, dbgen.TransferBlockedCleanupParams{
		ID:          cleanupID,
		OperationID: operationID,
	}))
}

func TransferBlockedCleanupResource(ctx context.Context, tx *sql.Tx, cleanupID, operationID, resourceKind, resourceID string) error {
	return store.RequireOne(dbgen.New(tx).TransferBlockedCleanupResource(ctx, dbgen.TransferBlockedCleanupResourceParams{
		ID:           cleanupID,
		OperationID:  operationID,
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
	}))
}

func CompletePendingCleanup(ctx context.Context, tx *sql.Tx, cleanupID, operationID string) error {
	return store.RequireOne(dbgen.New(tx).CompletePendingCleanup(ctx, dbgen.CompletePendingCleanupParams{
		ID:          cleanupID,
		OperationID: operationID,
	}))
}

func CompleteTransferredCleanup(ctx context.Context, tx *sql.Tx, cleanupID, operationID string) error {
	return store.RequireOne(dbgen.New(tx).CompleteTransferredCleanup(ctx, dbgen.CompleteTransferredCleanupParams{
		ID:          cleanupID,
		OperationID: operationID,
	}))
}

func GetPendingCleanupBody(ctx context.Context, db store.DBTX, cleanupID, operationID string) (string, error) {
	return dbgen.New(db).GetPendingCleanupBody(ctx, dbgen.GetPendingCleanupBodyParams{
		ID:          cleanupID,
		OperationID: operationID,
	})
}

func CleanupBody(ctx context.Context, db store.DBTX, cleanupID, operationID, resourceKind, resourceID, status string) (string, error) {
	return dbgen.New(db).CleanupBody(ctx, dbgen.CleanupBodyParams{
		ID:           cleanupID,
		OperationID:  operationID,
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
		Status:       status,
	})
}

func MatchingCleanupCount(ctx context.Context, db store.DBTX, cleanupID, operationID, resourceKind, resourceID, status, witnessHash string) (int64, error) {
	return dbgen.New(db).MatchingCleanupCount(ctx, dbgen.MatchingCleanupCountParams{
		ID:           cleanupID,
		OperationID:  operationID,
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
		Status:       status,
		WitnessHash:  witnessHash,
	})
}

func CleanupResourceCount(ctx context.Context, db store.DBTX, resourceKind, resourceID, status string) (int64, error) {
	return dbgen.New(db).CleanupResourceCount(ctx, dbgen.CleanupResourceCountParams{
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
		Status:       status,
	})
}

func CountPendingCleanupResource(ctx context.Context, db store.DBTX, resourceKind, resourceID string) (int64, error) {
	return dbgen.New(db).CountPendingCleanupResource(ctx, dbgen.CountPendingCleanupResourceParams{
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
	})
}

func CountUnfinishedCleanupResource(ctx context.Context, db store.DBTX, resourceKind, resourceID string) (int64, error) {
	return dbgen.New(db).CountUnfinishedCleanupResource(ctx, dbgen.CountUnfinishedCleanupResourceParams{
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
	})
}

func PendingCleanupResourceOwner(ctx context.Context, db store.DBTX, resourceKind, resourceID string) (string, error) {
	return dbgen.New(db).PendingCleanupResourceOwner(ctx, dbgen.PendingCleanupResourceOwnerParams{
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
	})
}

func RetireDeletionReceipt(ctx context.Context, tx *sql.Tx, path, operationID, stepKey string) error {
	return store.RequireOne(dbgen.New(tx).RetireDeletionReceipt(ctx, dbgen.RetireDeletionReceiptParams{
		Path:        path,
		OperationID: operationID,
		StepKey:     stepKey,
	}))
}

// AllocationCleanupFence keeps a detached pool member unavailable to every new
// resource workflow while its independent collector retains responsibility.
func AllocationCleanupFence(ctx context.Context, database store.DBTX, vm string, parent ResourceParent) error {
	pending, err := dbgen.New(database).CountPendingCleanupResource(ctx, dbgen.CountPendingCleanupResourceParams{
		ResourceKind: "direct_policy",
		ResourceID:   vm,
	})
	if err != nil {
		return err
	}
	if pending != 0 {
		return fmt.Errorf("%w: allocation has unresolved direct policy retirement", errs.ErrConflict)
	}
	owner, err := dbgen.New(database).PendingCleanupResourceOwner(ctx, dbgen.PendingCleanupResourceOwnerParams{
		ResourceKind: "supply_cleanup",
		ResourceID:   vm,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	collector, ok := parent.(SupplyCleanupAuthority)
	if !ok {
		return fmt.Errorf("%w: allocation is fenced by independent supply cleanup", errs.ErrConflict)
	}
	collectorID, valid := collector.SupplyCleanupOperation()
	if !valid || collectorID != owner {
		return fmt.Errorf("%w: allocation is fenced by independent supply cleanup", errs.ErrConflict)
	}
	return nil
}

// CaptureCleanupTarget identifies the exact source instance and the retained
// cleanup state expected at this transaction boundary.
type CaptureCleanupTarget struct {
	VMID     string
	Instance string
	Status   string
}

// CaptureCleanupProof checks historical publication separately from the current
// cleanup destination. Publication never by itself retires raw VMM output.
func CaptureCleanupProof(ctx context.Context, tx *sql.Tx, step CaptureStep, target CaptureCleanupTarget) error {
	vm, instance, status := target.VMID, target.Instance, target.Status
	current, err := LoadCaptureInTx(ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, step) || step.Status != "succeeded" || step.State.Phase != "complete" || step.State.ResumeRequired || !step.State.Materialized || !step.State.ArtifactsSynced || !storage.CompleteCaptureFiles(step.State.Files) || step.State.Boundary == nil || step.Input.Source.Candidate != vm || step.Input.Request.ExpectedInstance != instance {
		return fmt.Errorf("raw capture lacks frozen publication proof")
	}
	r := step.Input.Source.Input.Resource
	if step.State.Boundary.Path != filepath.Join(r.Dir, "capture", step.OperationID) {
		return fmt.Errorf("raw capture boundary differs from historical source")
	}
	body, err := dbgen.New(tx).CleanupBody(ctx, dbgen.CleanupBodyParams{
		ID:           "capture:" + step.OperationID,
		OperationID:  step.OperationID,
		ResourceKind: "capture",
		ResourceID:   vm,
		Status:       status,
	})
	if err != nil {
		return err
	}
	if body != step.Hash {
		return fmt.Errorf("raw capture cleanup input changed")
	}
	count, err := CountStepImageHolder(ctx, tx, step.OperationID, r.Config.Image)
	if err != nil || count != 1 {
		return fmt.Errorf("raw capture image dependency missing: %v", err)
	}
	if count, err = CountVMSourceCaptureStep(ctx, tx, vm, step.OperationID); err != nil || count != 1 {
		return fmt.Errorf("raw capture source VM holder missing: %v", err)
	}
	return nil
}
