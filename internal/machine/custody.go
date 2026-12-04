package machine

import (
	"context"
	"fmt"
	"strings"

	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
)

// CostHolder names one concrete holder of a charged quota row. The identities
// keep the shape the retired quota reference registry recorded, but each one is
// derived from a business row or operation step rather than stored separately.
type CostHolder struct {
	Kind string
	ID   string
}

// CountPendingStorageCostHolders counts every derived holder of a pending_storage cost row.
func CountPendingStorageCostHolders(ctx context.Context, db store.DBTX, cost tenant.CostIdentity) (int64, error) {
	op, step, err := pendingStorageStep(cost)
	if err != nil {
		return 0, err
	}
	return dbgen.New(db).CountPendingStorageCostHolders(ctx, dbgen.CountPendingStorageCostHoldersParams{
		SourceOperationID: op,
		StepKey:           step,
	})
}

// CountPendingStorageCostHolder verifies one concrete holder of a pending_storage cost row.
func CountPendingStorageCostHolder(ctx context.Context, db store.DBTX, cost tenant.CostIdentity, holder CostHolder) (int64, error) {
	op, step, err := pendingStorageStep(cost)
	if err != nil {
		return 0, err
	}
	return dbgen.New(db).CountPendingStorageCostHolder(ctx, dbgen.CountPendingStorageCostHolderParams{
		SourceOperationID: op,
		StepKey:           step,
		HolderKind:        holder.Kind,
		HolderID:          holder.ID,
	})
}

// CountSnapshotCostHolders counts every derived holder of a snapshot cost row.
func CountSnapshotCostHolders(ctx context.Context, db store.DBTX, snapshotID string) (int64, error) {
	return dbgen.New(db).CountSnapshotCostHolders(ctx, snapshotID)
}

// CountSnapshotCostHolder verifies one concrete holder of a snapshot cost row.
func CountSnapshotCostHolder(ctx context.Context, db store.DBTX, snapshotID string, holder CostHolder) (int64, error) {
	return dbgen.New(db).CountSnapshotCostHolder(ctx, dbgen.CountSnapshotCostHolderParams{
		SnapshotID: snapshotID,
		HolderKind: holder.Kind,
		HolderID:   holder.ID,
	})
}

// pendingStorageStep splits `<operation>:<step key>`; the suffix already is the
// step key that froze the budget, so no second mapping can drift.
func pendingStorageStep(cost tenant.CostIdentity) (string, string, error) {
	index := strings.LastIndex(cost.Key, ":")
	if index <= 0 || index == len(cost.Key)-1 {
		return "", "", fmt.Errorf("pending storage cost %q lacks an operation and step", cost.Key)
	}
	operationID, stepKey := cost.Key[:index], cost.Key[index+1:]
	if cost.SourceOperation != "" && cost.SourceOperation != operationID {
		return "", "", fmt.Errorf("pending storage cost %q contradicts its original operation", cost.Key)
	}
	return operationID, stepKey, nil
}
