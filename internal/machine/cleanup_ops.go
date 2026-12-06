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

// CleanupIntent identifies a durable cleanup responsibility record bound to one resource and step.
type CleanupIntent struct {
	ID           string
	ResourceKind string
	ResourceID   string
	WitnessHash  string
	OperationID  string
	StepKey      string
}

// CleanupQuery selects an existing cleanup responsibility row by resource, operation, and status.
type CleanupQuery struct {
	ID           string
	OperationID  string
	ResourceKind string
	ResourceID   string
	Status       string
	WitnessHash  string
}

func InsertCleanupIntent(ctx context.Context, tx *sql.Tx, intent CleanupIntent) error {
	return store.RequireOne(dbgen.New(tx).InsertCleanupIntent(ctx, dbgen.InsertCleanupIntentParams{
		ID:           intent.ID,
		ResourceKind: intent.ResourceKind,
		ResourceID:   intent.ResourceID,
		WitnessHash:  intent.WitnessHash,
		OperationID:  intent.OperationID,
		StepKey:      intent.StepKey,
	}))
}

func InsertBlockedCleanup(ctx context.Context, tx *sql.Tx, intent CleanupIntent) error {
	return store.RequireOne(dbgen.New(tx).InsertBlockedCleanup(ctx, dbgen.InsertBlockedCleanupParams{
		ID:           intent.ID,
		ResourceKind: intent.ResourceKind,
		ResourceID:   intent.ResourceID,
		WitnessHash:  intent.WitnessHash,
		OperationID:  intent.OperationID,
		StepKey:      intent.StepKey,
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

func CleanupBody(ctx context.Context, db store.DBTX, query CleanupQuery) (string, error) {
	return dbgen.New(db).CleanupBody(ctx, dbgen.CleanupBodyParams{
		ID:           query.ID,
		OperationID:  query.OperationID,
		ResourceKind: query.ResourceKind,
		ResourceID:   query.ResourceID,
		Status:       query.Status,
	})
}

func MatchingCleanupCount(ctx context.Context, db store.DBTX, query CleanupQuery) (int64, error) {
	return dbgen.New(db).MatchingCleanupCount(ctx, dbgen.MatchingCleanupCountParams{
		ID:           query.ID,
		OperationID:  query.OperationID,
		ResourceKind: query.ResourceKind,
		ResourceID:   query.ResourceID,
		Status:       query.Status,
		WitnessHash:  query.WitnessHash,
	})
}

func CleanupResourceCount(ctx context.Context, db store.DBTX, resourceKind, resourceID, status string) (int64, error) {
	return dbgen.New(db).CleanupResourceCount(ctx, dbgen.CleanupResourceCountParams{
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
		Status:       status,
	})
}

func CountUnfinishedCleanupResource(ctx context.Context, db store.DBTX, resourceKind, resourceID string) (int64, error) {
	return dbgen.New(db).CountUnfinishedCleanupResource(ctx, dbgen.CountUnfinishedCleanupResourceParams{
		ResourceKind: resourceKind,
		ResourceID:   resourceID,
	})
}

// ClearDeletionClaim releases the deletion claim row for (operationID, stepKey, path)
// after the caller has independently verified deletion absence on disk.
func ClearDeletionClaim(ctx context.Context, tx *sql.Tx, operationID, stepKey, path string) error {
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
	current, err := LoadCapture(ctx, tx, step.OperationID)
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
