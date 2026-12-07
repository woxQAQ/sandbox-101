package tenant

import (
	"context"
	"errors"
	"log/slog"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/tenant/internal/dbgen"
)

// Domain errors describing tenant quota and administration boundaries.
var (
	ErrQuotaExceeded = errors.New("tenant quota exceeded")
	ErrInvalid       = errors.New("invalid tenant parameters")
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
		return errs.Fail(ErrQuotaExceeded, "tenant.check_budget.slots",
			slog.String("tenant", tenantID),
			slog.Int64("used", used.Slots),
			slog.Int64("add", add.Slots),
			slog.Int64("limit", limits.MaxSandboxes),
		)
	}
	if used.StorageMiB+add.StorageMiB > limits.MaxStorageMiB {
		return errs.Fail(ErrQuotaExceeded, "tenant.check_budget.storage",
			slog.String("tenant", tenantID),
			slog.Int64("used_mib", used.StorageMiB),
			slog.Int64("add_mib", add.StorageMiB),
			slog.Int64("limit_mib", limits.MaxStorageMiB),
		)
	}
	return nil
}
