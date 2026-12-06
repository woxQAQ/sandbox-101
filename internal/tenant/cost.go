package tenant

import (
	"context"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant/internal/dbgen"
)

// Usage is the current slot and storage usage derived directly from active
// sandboxes, build VMs, and snapshots owned by a tenant.
type Usage struct {
	Slots      int64
	StorageMiB int64
}

// CurrentUsage aggregates a tenant's active slot and storage usage.
func CurrentUsage(ctx context.Context, db store.DBTX, tenantID string) (Usage, error) {
	row, err := dbgen.New(db).GetUsage(ctx, tenantID)
	return Usage{
		Slots:      row.Slots,
		StorageMiB: row.StorageMib,
	}, err
}

// CheckBudget loads tenant limits and current usage in db and verifies that
// adding add stays within the tenant's quota.
func CheckBudget(ctx context.Context, db store.DBTX, tenantID string, add Usage) error {
	limits, err := LoadLimits(ctx, db, tenantID)
	if err != nil {
		return err
	}
	used, err := CurrentUsage(ctx, db, tenantID)
	if err != nil {
		return err
	}
	if used.Slots+add.Slots > limits.MaxSandboxes {
		return fmt.Errorf("%w: tenant sandbox limit reached (%d+%d > %d)", errs.ErrExhausted, used.Slots, add.Slots, limits.MaxSandboxes)
	}
	if used.StorageMiB+add.StorageMiB > limits.MaxStorageMiB {
		return fmt.Errorf("%w: tenant storage limit reached (%d+%d > %d MiB)", errs.ErrExhausted, used.StorageMiB, add.StorageMiB, limits.MaxStorageMiB)
	}
	return nil
}
