package machine

import (
	"context"

	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

// Holder proofs name concrete business rows instead of a generic reference
// registry: a VM is held by its owning sandbox or the cleanup step that took it
// over, a snapshot by its publication, backings, source leases, sleepers and
// deletion step, and an image by the steps, VM generation or snapshot that was
// admitted against it. Queries keep the exact identity; a missing row is never
// read as "no holder".

// CountStepImageHolder verifies one step still carries the image identity it
// was admitted from.
func CountStepImageHolder(ctx context.Context, db store.DBTX, operationID, imageDigest string) (int64, error) {
	return dbgen.New(db).CountStepImageHolder(ctx, dbgen.CountStepImageHolderParams{
		OperationID: operationID,
		ImageDigest: imageDigest,
	})
}

// CountVMImageHolder verifies a VM's current generation keeps the image alive.
func CountVMImageHolder(ctx context.Context, db store.DBTX, vmID, imageDigest string) (int64, error) {
	return dbgen.New(db).CountVMImageHolder(ctx, dbgen.CountVMImageHolderParams{
		VmID:        vmID,
		ImageDigest: imageDigest,
	})
}

// CountSnapshotImageHolder verifies a completed snapshot keeps its capture's
// image alive.
func CountSnapshotImageHolder(ctx context.Context, db store.DBTX, snapshotID, imageDigest string) (int64, error) {
	return dbgen.New(db).CountSnapshotImageHolder(ctx, dbgen.CountSnapshotImageHolderParams{
		SnapshotID:  snapshotID,
		ImageDigest: imageDigest,
	})
}

// CountVMOwnerHolders counts the single responsibility holder of one VM: the
// sandbox that still owns it or the armed/pending cleanup step that took over.
func CountVMOwnerHolders(ctx context.Context, db store.DBTX, vmID string) (int64, error) {
	return dbgen.New(db).CountVMOwnerHolders(ctx, vmID)
}

// VMCaptureSteps enumerates every capture step whose frozen source VM is vmID,
// independent of the captured generation or the current VM owner.
func VMCaptureSteps(ctx context.Context, db store.DBTX, vmID string) ([]string, error) {
	return dbgen.New(db).ListVMCaptureSteps(ctx, vmID)
}

// CountSnapshotHolders counts every durable holder of one snapshot identity:
// publication (or deletion takeover), memory backings, source leases and
// paused sleepers.
func CountSnapshotHolders(ctx context.Context, db store.DBTX, snapshotID string) (int64, error) {
	return dbgen.New(db).CountSnapshotHolders(ctx, snapshotID)
}

// SnapshotBackingHolders enumerates the generations whose memory backing still
// reads from the snapshot. Each holder is the original resource operation.
func SnapshotBackingHolders(ctx context.Context, db store.DBTX, snapshotID string) ([]string, error) {
	return dbgen.New(db).ListSnapshotBackingHolders(ctx, snapshotID)
}

// CountSnapshotPublicationHolder counts the snapshot row that still retains its
// own publication, which the deletion handoff replaces.
func CountSnapshotPublicationHolder(ctx context.Context, db store.DBTX, snapshotID string) (int64, error) {
	return dbgen.New(db).CountSnapshotPublicationHolder(ctx, snapshotID)
}

// CountSnapshotDeletionHolder counts the admitted deletion step that took over
// the snapshot publication.
func CountSnapshotDeletionHolder(ctx context.Context, db store.DBTX, snapshotID string) (int64, error) {
	return dbgen.New(db).CountSnapshotDeletionHolder(ctx, snapshotID)
}

// CountVMSourceCaptureStep verifies one capture step still holds the exact
// source VM it was admitted for.
func CountVMSourceCaptureStep(ctx context.Context, db store.DBTX, vmID, operationID string) (int64, error) {
	return dbgen.New(db).CountVMSourceCaptureStep(ctx, dbgen.CountVMSourceCaptureStepParams{
		VmID:        vmID,
		OperationID: operationID,
	})
}

// CountSnapshotBackingHolder verifies one generation's memory backing still
// reads from the snapshot.
func CountSnapshotBackingHolder(ctx context.Context, db store.DBTX, snapshotID, operationID string) (int64, error) {
	return dbgen.New(db).CountSnapshotBackingHolder(ctx, dbgen.CountSnapshotBackingHolderParams{
		SnapshotID:  snapshotID,
		OperationID: operationID,
	})
}

// CountGenerationHolder verifies the retained generation row that answers for
// one VM and original resource operation.
func CountGenerationHolder(ctx context.Context, db store.DBTX, vmID, operationID string) (int64, error) {
	return dbgen.New(db).CountGenerationHolder(ctx, dbgen.CountGenerationHolderParams{
		VmID:        vmID,
		OperationID: operationID,
	})
}

// CountSnapshotLiveHolders counts holders of one snapshot other than its own
// catalog row, so an unpublished capture identity can still be discarded.
func CountSnapshotLiveHolders(ctx context.Context, db store.DBTX, snapshotID string) (int64, error) {
	return dbgen.New(db).CountSnapshotLiveHolders(ctx, snapshotID)
}
