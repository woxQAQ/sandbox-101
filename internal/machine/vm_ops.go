package machine

import (
	"context"
	"database/sql"

	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

func nullID(id string) sql.NullString {
	return sql.NullString{
		String: id,
		Valid:  id != "",
	}
}

func ClaimRunning(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).ClaimRunning(ctx, dbgen.ClaimRunningParams{
		Owner:    nullID(owner),
		ID:       vmID,
		Instance: instance,
	}))
}

func ClaimStopped(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).ClaimStopped(ctx, dbgen.ClaimStoppedParams{
		Owner:    nullID(owner),
		ID:       vmID,
		Instance: instance,
	}))
}

func ClaimForDeletion(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).ClaimForDeletion(ctx, dbgen.ClaimForDeletionParams{
		Owner:    nullID(owner),
		ID:       vmID,
		Instance: instance,
	}))
}

func TransferOwnership(ctx context.Context, tx *sql.Tx, vmID, instance, previousOwner, nextOwner string) error {
	return store.RequireOne(dbgen.New(tx).TransferOwnership(ctx, dbgen.TransferOwnershipParams{
		NextOwner:     nullID(nextOwner),
		ID:            vmID,
		PreviousOwner: nullID(previousOwner),
		Instance:      instance,
	}))
}

func ReleaseOwnership(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).ReleaseOwnership(ctx, dbgen.ReleaseOwnershipParams{
		ID:              vmID,
		CurrentInstance: instance,
		OperationID:     nullID(owner),
	}))
}

func ReleaseStoppedOwnership(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).ReleaseStoppedOwnership(ctx, dbgen.ReleaseStoppedOwnershipParams{
		ID:              vmID,
		CurrentInstance: instance,
		OperationID:     nullID(owner),
	}))
}

func RecordCreatedInstance(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).RecordCreatedInstance(ctx, dbgen.RecordCreatedInstanceParams{
		CurrentInstance: instance,
		ID:              vmID,
		OperationID:     nullID(owner),
	}))
}

func CompleteStart(ctx context.Context, tx *sql.Tx, vmID, instance, owner string, observation *loomtypes.Observation) error {
	return store.RequireOne(dbgen.New(tx).CompleteStart(ctx, dbgen.CompleteStartParams{
		ObservationHash: observationHash(observation),
		ID:              vmID,
		OperationID:     nullID(owner),
		CurrentInstance: instance,
	}))
}

func PublishInstanceObservation(ctx context.Context, tx *sql.Tx, vmID, operationID string, resource loomtypes.Resource, observation *loomtypes.Observation) error {
	return store.RequireOne(dbgen.New(tx).PublishInstanceObservation(ctx, dbgen.PublishInstanceObservationParams{
		ObservationHash: observationHash(observation),
		Instance:        resource.Instance,
		VmID:            vmID,
		OperationID:     operationID,
		ResourceHash:    workflow.Digest(workflow.Encode(resource)),
	}))
}

func RecordStopped(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).RecordStopped(ctx, dbgen.RecordStoppedParams{
		ID:              vmID,
		CurrentInstance: instance,
		OperationID:     nullID(owner),
	}))
}

func CompleteStop(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).CompleteStop(ctx, dbgen.CompleteStopParams{
		ID:              vmID,
		OperationID:     nullID(owner),
		CurrentInstance: instance,
	}))
}

func DeleteStopped(ctx context.Context, tx *sql.Tx, vmID, instance, owner string) error {
	return store.RequireOne(dbgen.New(tx).DeleteStopped(ctx, dbgen.DeleteStoppedParams{
		ID:              vmID,
		OperationID:     nullID(owner),
		CurrentInstance: instance,
	}))
}

func CountVMBackings(ctx context.Context, db store.DBTX, vmID string) (int64, error) {
	return dbgen.New(db).CountVMBackings(ctx, vmID)
}

func InsertBacking(ctx context.Context, tx *sql.Tx, vmID, operationID, memoryPath, digest, sourceSnapshotID string) error {
	return store.RequireOne(dbgen.New(tx).InsertBacking(ctx, dbgen.InsertBackingParams{
		Path:             memoryPath,
		FileDigest:       digest,
		SourceSnapshotID: sourceSnapshotID,
		VmID:             vmID,
		OperationID:      operationID,
	}))
}

func CountBacking(ctx context.Context, db store.DBTX, memoryPath string) (int64, error) {
	return dbgen.New(db).CountBacking(ctx, memoryPath)
}

func CountMatchingBacking(ctx context.Context, db store.DBTX, memoryPath, vmID, digest string) (int64, error) {
	return dbgen.New(db).CountMatchingBacking(ctx, dbgen.CountMatchingBackingParams{
		MemoryPath:   memoryPath,
		VmID:         vmID,
		MemoryDigest: digest,
	})
}

func CountStepLease(ctx context.Context, db store.DBTX, operationID, stepKey string) (int64, error) {
	return dbgen.New(db).CountStepLease(ctx, dbgen.CountStepLeaseParams{
		OperationID: operationID,
		StepKey:     stepKey,
	})
}

func CountSourceLease(ctx context.Context, db store.DBTX, snapshotID, operationID, stepKey string) (int64, error) {
	return dbgen.New(db).CountSourceLease(ctx, dbgen.CountSourceLeaseParams{
		SnapshotID:  snapshotID,
		OperationID: operationID,
		StepKey:     stepKey,
	})
}

func DeleteSourceLease(ctx context.Context, tx *sql.Tx, snapshotID, operationID, stepKey string) error {
	return store.RequireOne(dbgen.New(tx).DeleteSourceLease(ctx, dbgen.DeleteSourceLeaseParams{
		SnapshotID:  snapshotID,
		OperationID: operationID,
		StepKey:     stepKey,
	}))
}

func InsertResourceStep(ctx context.Context, tx *sql.Tx, operationID, action, inputHash string, input, progress []byte, candidateVMID, expectedInstance, imageDigest string) error {
	return store.RequireOne(dbgen.New(tx).InsertResourceStep(ctx, dbgen.InsertResourceStepParams{
		OperationID:         operationID,
		Action:              action,
		InputHash:           inputHash,
		Input:               input,
		Progress:            progress,
		CandidateResourceID: candidateVMID,
		ExpectedInstance:    expectedInstance,
		ImageDigest:         imageDigest,
	}))
}
