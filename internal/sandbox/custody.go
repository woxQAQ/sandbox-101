package sandbox

import (
	"context"
	"fmt"

	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
)

// CountVMOwnerHolders counts the single responsibility holder of one VM: the
// sandbox that still owns it or the armed/pending cleanup step that took over.
func CountVMOwnerHolders(ctx context.Context, db store.DBTX, vmID string) (int64, error) {
	return dbgen.New(db).CountVMOwnerHolders(ctx, vmID)
}

// countCostHolders counts every derived holder of one tenant cost row. A cost
// row may only be retired when this count shows the exact set the caller
// proved; an unsupported kind is an error, never "no holder".
func countCostHolders(ctx context.Context, db store.DBTX, cost tenant.CostIdentity) (int64, error) {
	queries := dbgen.New(db)
	switch cost.Kind {
	case "sandbox_slot", "build_slot":
		return queries.CountSlotCostHolders(ctx, dbgen.CountSlotCostHoldersParams{
			SandboxID: cost.Key,
			TenantID:  cost.TenantID,
		})
	case "vm_disk":
		if cost.SourceOperation == "" {
			return 0, fmt.Errorf("cost %s/%s lacks its original operation", cost.Kind, cost.Key)
		}
		return queries.CountDiskCostHolders(ctx, cost.SourceOperation)
	case "pending_storage":
		return machine.CountPendingStorageCostHolders(ctx, db, cost)
	case "snapshot":
		return machine.CountSnapshotCostHolders(ctx, db, cost.Key)
	}
	return 0, fmt.Errorf("unsupported cost kind for custody: %q", cost.Kind)
}

// CountCostHolder counts the exact business holder of one tenant cost row.
func CountCostHolder(ctx context.Context, db store.DBTX, cost tenant.CostIdentity, holder machine.CostHolder) (int64, error) {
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
		if cost.SourceOperation == "" {
			return 0, fmt.Errorf("cost %s/%s lacks its original operation", cost.Kind, cost.Key)
		}
		return queries.CountDiskCostHolder(ctx, dbgen.CountDiskCostHolderParams{
			SourceOperationID: cost.SourceOperation,
			HolderKind:        holder.Kind,
			HolderID:          holder.ID,
		})
	case "pending_storage":
		return machine.CountPendingStorageCostHolder(ctx, db, cost, holder)
	case "snapshot":
		return machine.CountSnapshotCostHolder(ctx, db, cost.Key, holder)
	}
	return 0, fmt.Errorf("unsupported cost kind for custody: %q", cost.Kind)
}
