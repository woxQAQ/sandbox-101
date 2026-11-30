package machine

import (
	"context"

	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

// CountVMHostCharge reports whether the live VM row still carries exactly the
// frozen logical runtime budget. Release, discard and provisioning proofs use it
// in place of the retired capacity ledger row; a missing or changed bound keeps
// the responsibility open.
func CountVMHostCharge(ctx context.Context, db store.DBTX, vmID string, bound quota.HostBound) (int64, error) {
	return dbgen.New(db).CountVMHostCharge(ctx, dbgen.CountVMHostChargeParams{
		VmID:          vmID,
		HostBytes:     bound.Bytes,
		HostMemoryMib: bound.MemoryMiB,
		HostVcpus:     bound.CPUs,
	})
}

// CountSnapshotHostCharge reports whether the live publication row still carries
// exactly the capture peak its admission froze.
func CountSnapshotHostCharge(ctx context.Context, db store.DBTX, snapshotID string, bytes int64) (int64, error) {
	return dbgen.New(db).CountSnapshotHostCharge(ctx, dbgen.CountSnapshotHostChargeParams{
		SnapshotID: snapshotID,
		HostBytes:  bytes,
	})
}
