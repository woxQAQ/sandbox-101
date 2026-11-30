package machine

import (
	"context"
	"fmt"
	"strings"

	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

// CostHolder names one concrete holder of a charged quota row. The identities
// keep the shape the retired quota reference registry recorded, but each one is
// derived from a business row or operation step rather than stored separately.
type CostHolder struct {
	Kind string
	ID   string
}

// CountCostHolders counts every derived holder of one tenant cost row. A cost
// row may only be retired when this count shows the exact set the caller
// proved; an unsupported kind is an error, never "no holder".
func CountCostHolders(ctx context.Context, db store.DBTX, cost quota.CostIdentity) (int64, error) {
	queries := dbgen.New(db)
	switch cost.Kind {
	case "sandbox_slot", "build_slot":
		return queries.CountSlotCostHolders(ctx, dbgen.CountSlotCostHoldersParams{
			SandboxID: cost.Key,
			TenantID:  cost.TenantID,
		})
	case "vm_disk":
		if err := requireCostSource(cost); err != nil {
			return 0, err
		}
		return queries.CountDiskCostHolders(ctx, cost.SourceOperation)
	case "pending_storage":
		op, step, err := pendingStorageStep(cost)
		if err != nil {
			return 0, err
		}
		return queries.CountPendingStorageCostHolders(ctx, dbgen.CountPendingStorageCostHoldersParams{
			SourceOperationID: op,
			StepKey:           step,
		})
	case "snapshot":
		return queries.CountSnapshotCostHolders(ctx, cost.Key)
	}
	return 0, fmt.Errorf("unsupported cost kind for custody: %q", cost.Kind)
}

// CountCostHolder counts the exact business holder of one tenant cost row. The
// caller still has to compare the full derived set through CountCostHolders
// before retiring anything; this query only names one responsibility.
func CountCostHolder(ctx context.Context, db store.DBTX, cost quota.CostIdentity, holder CostHolder) (int64, error) {
	queries := dbgen.New(db)
	switch cost.Kind {
	case "sandbox_slot", "build_slot":
		return queries.CountSlotCostHolder(ctx, dbgen.CountSlotCostHolderParams{
			SandboxID:  cost.Key,
			TenantID:   cost.TenantID,
			HolderKind: holder.Kind,
			HolderID:   holder.ID,
		})
	case "vm_disk":
		if err := requireCostSource(cost); err != nil {
			return 0, err
		}
		return queries.CountDiskCostHolder(ctx, dbgen.CountDiskCostHolderParams{
			SourceOperationID: cost.SourceOperation,
			HolderKind:        holder.Kind,
			HolderID:          holder.ID,
		})
	case "pending_storage":
		op, step, err := pendingStorageStep(cost)
		if err != nil {
			return 0, err
		}
		return queries.CountPendingStorageCostHolder(ctx, dbgen.CountPendingStorageCostHolderParams{
			SourceOperationID: op,
			StepKey:           step,
			HolderKind:        holder.Kind,
			HolderID:          holder.ID,
		})
	case "snapshot":
		return queries.CountSnapshotCostHolder(ctx, dbgen.CountSnapshotCostHolderParams{
			SnapshotID: cost.Key,
			HolderKind: holder.Kind,
			HolderID:   holder.ID,
		})
	}
	return 0, fmt.Errorf("unsupported cost kind for custody: %q", cost.Kind)
}

// requireCostSource keeps a vm_disk proof from silently matching nothing when
// the caller lost the original resource operation.
func requireCostSource(cost quota.CostIdentity) error {
	if cost.SourceOperation == "" {
		return fmt.Errorf("cost %s/%s lacks its original operation", cost.Kind, cost.Key)
	}
	return nil
}

// pendingStorageStep splits `<operation>:<step key>`; the suffix already is the
// step key that froze the budget, so no second mapping can drift.
func pendingStorageStep(cost quota.CostIdentity) (string, string, error) {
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
