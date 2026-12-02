package supply

import (
	"context"

	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply/internal/dbgen"
)

// ResourceUsage reads retained supply users through the caller's database snapshot.
type ResourceUsage struct{}

func (ResourceUsage) VMUsers(ctx context.Context, query store.DBTX, id string) (int64, error) {
	return dbgen.New(query).CountWarmVM(ctx, id)
}

// Usage exposes supply's retained usage counts as machine's usage port.
func Usage() machine.SupplyUsage {
	usage := ResourceUsage{}
	return machine.SupplyUsage{
		PoolSnapshotUsers: usage.PoolSnapshotUsers,
		VMUsers:           usage.VMUsers,
	}
}

// WarmMembers counts ready, unclaimed warm members across the caller's scope.
func (ResourceUsage) WarmMembers(ctx context.Context, query store.DBTX) (int64, error) {
	return dbgen.New(query).CountWarmMembers(ctx)
}

// PoolSnapshotUsers counts ready warm members for one tenant snapshot. The
// succeeded refill and its unclaimed clone identify the member.
func (ResourceUsage) PoolSnapshotUsers(ctx context.Context, query store.DBTX, tenantID, snapshotID string) (int64, error) {
	return dbgen.New(query).CountWarmSnapshot(ctx, refillPoolKey(tenantID, snapshotID))
}

// snapshotResource is the shared view of one published snapshot's identity and
// the machine source proof used by supply workflows.
func snapshotResource(spec ProvisionSpec, source machine.SnapshotSource) ProvisionSpec {
	spec.Image = source.Snapshot.Manifest.Config.Image
	spec.Shape = source.Snapshot.Manifest.Config.Shape
	spec.SnapshotID = source.Snapshot.ID
	return spec
}
