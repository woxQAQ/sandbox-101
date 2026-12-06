package tenant

import (
	"context"

	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant/internal/dbgen"
)

// SlotBudget fixes the allocation's quota category and units independently of
// its physical network slot. Unclaimed warm allocations consume zero units.
type SlotBudget struct {
	Kind  string `json:"kind"`
	Units int64  `json:"units"`
}

type Usage struct {
	Slots      int64
	StorageMiB int64
}

// CostIdentity retains the operation that originally assumed this cost.
type CostIdentity struct {
	TenantID        string
	Kind            string
	Key             string
	SourceOperation string
}

type Cost struct {
	CostIdentity

	Slots      int64
	StorageMiB int64
}

// CountCost includes every tenant, so duplicate custody cannot be hidden by a scoped lookup.
func CountCost(ctx context.Context, db store.DBTX, kind, key string) (int64, error) {
	return dbgen.New(db).CountCost(ctx, dbgen.CountCostParams{
		Kind:        kind,
		ResourceKey: key,
	})
}

// CountStorageCost verifies one exact storage charge row owned by cost and storageMiB.
func CountStorageCost(ctx context.Context, db store.DBTX, cost CostIdentity, storageMiB int64) (int64, error) {
	return dbgen.New(db).CountStorageCost(ctx, dbgen.CountStorageCostParams{
		TenantID:          cost.TenantID,
		Kind:              cost.Kind,
		ResourceKey:       cost.Key,
		StorageMib:        storageMiB,
		SourceOperationID: cost.SourceOperation,
	})
}

// CountMatchingCost verifies one exact slot and storage charge row owned by cost.
func CountMatchingCost(ctx context.Context, db store.DBTX, cost Cost) (int64, error) {
	return dbgen.New(db).CountMatchingCost(ctx, dbgen.CountMatchingCostParams{
		TenantID:          cost.TenantID,
		Kind:              cost.Kind,
		ResourceKey:       cost.Key,
		SourceOperationID: cost.SourceOperation,
		SandboxSlots:      cost.Slots,
		StorageMib:        cost.StorageMiB,
	})
}

// FundedUsage requires existing charges. SUM remains NULL for missing funding,
// so the generated integer scan rejects it rather than interpreting it as zero.
func FundedUsage(ctx context.Context, db store.DBTX, tenantID string) (Usage, error) {
	row, err := dbgen.New(db).GetFundedUsage(ctx, tenantID)
	return Usage{
		Slots:      row.SandboxSlots,
		StorageMiB: row.StorageMib,
	}, err
}

// CurrentUsage sums all currently held sandbox slots and storage MiB for tenantID, returning zero when none exist.
func CurrentUsage(ctx context.Context, db store.DBTX, tenantID string) (Usage, error) {
	row, err := dbgen.New(db).GetUsage(ctx, tenantID)
	return Usage{
		Slots:      row.Slots,
		StorageMiB: row.StorageMib,
	}, err
}

// AddCost records one new tenant quota charge row in the caller's transaction.
func AddCost(ctx context.Context, db store.DBTX, cost Cost) error {
	return store.RequireOne(dbgen.New(db).InsertCost(ctx, dbgen.InsertCostParams{
		TenantID:          cost.TenantID,
		Kind:              cost.Kind,
		ResourceKey:       cost.Key,
		SourceOperationID: cost.SourceOperation,
		SandboxSlots:      cost.Slots,
		StorageMib:        cost.StorageMiB,
	}))
}

// ChargeWarmSlot upgrades a zero-slot warm member charge row to 1 active sandbox slot.
func ChargeWarmSlot(ctx context.Context, db store.DBTX, tenantID, key, sourceOperation string) error {
	return store.RequireOne(dbgen.New(db).ChargeWarmSlot(ctx, dbgen.ChargeWarmSlotParams{
		TenantID:          tenantID,
		ResourceKey:       key,
		SourceOperationID: sourceOperation,
	}))
}

// RetireCostAtKey deletes one tenant charge row matched by tenant, kind, and key without requiring source operation identity.
func RetireCostAtKey(ctx context.Context, db store.DBTX, tenantID, kind, key string) error {
	return store.RequireOne(dbgen.New(db).DeleteCostAtKey(ctx, dbgen.DeleteCostAtKeyParams{
		TenantID:    tenantID,
		Kind:        kind,
		ResourceKey: key,
	}))
}

// RetireMatchingCost deletes one tenant charge row only when tenant, identity, slots, and storage MiB all match.
func RetireMatchingCost(ctx context.Context, db store.DBTX, cost Cost) error {
	return store.RequireOne(dbgen.New(db).DeleteMatchingCost(ctx, dbgen.DeleteMatchingCostParams{
		TenantID:          cost.TenantID,
		Kind:              cost.Kind,
		ResourceKey:       cost.Key,
		SandboxSlots:      cost.Slots,
		StorageMib:        cost.StorageMiB,
		SourceOperationID: cost.SourceOperation,
	}))
}

// RetireCost deletes one tenant charge row matched by its full CostIdentity including SourceOperation.
func RetireCost(ctx context.Context, db store.DBTX, cost CostIdentity) error {
	return store.RequireOne(dbgen.New(db).DeleteCost(ctx, dbgen.DeleteCostParams{
		TenantID:          cost.TenantID,
		Kind:              cost.Kind,
		ResourceKey:       cost.Key,
		SourceOperationID: cost.SourceOperation,
	}))
}
