package supply

import (
	"context"

	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply/internal/dbgen"
)

// PoolSnapshotUsers counts ready warm members for one tenant snapshot. The
// succeeded refill and its unclaimed clone identify the member.
func PoolSnapshotUsers(ctx context.Context, db store.DBTX, tenantID, snapshotID string) (int64, error) {
	return dbgen.New(db).CountWarmSnapshot(ctx, refillPoolKey(tenantID, snapshotID))
}

// ResourceUsage reads retained supply users through the caller's database snapshot.
type ResourceUsage struct{}

func (ResourceUsage) VMUsers(ctx context.Context, query store.DBTX, id string) (int64, error) {
	return dbgen.New(query).CountWarmVM(ctx, id)
}

// WarmMembers counts ready, unclaimed warm members across the caller's scope.
func (ResourceUsage) WarmMembers(ctx context.Context, query store.DBTX) (int64, error) {
	return dbgen.New(query).CountWarmMembers(ctx)
}

// PoolSnapshotUsers counts ready warm members for one tenant snapshot. The
// succeeded refill and its unclaimed clone identify the member.
func (ResourceUsage) PoolSnapshotUsers(ctx context.Context, query store.DBTX, tenantID, snapshotID string) (int64, error) {
	return PoolSnapshotUsers(ctx, query, tenantID, snapshotID)
}

// snapshotResource is the shared view of one published snapshot's identity and
// the machine source proof used by supply workflows.
func snapshotResource(spec sandbox.ProvisionSpec, source machine.SnapshotSource) sandbox.ProvisionSpec {
	spec.Image = source.Snapshot.Manifest.Config.Image
	spec.Shape = source.Snapshot.Manifest.Config.Shape
	spec.SnapshotID = source.Snapshot.ID
	return spec
}
