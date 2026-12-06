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

// ResourceStepIntent fixes the initial durable payload and identity of one resource step.
type ResourceStepIntent struct {
	OperationID      string
	Action           string
	InputHash        string
	Input            []byte
	Progress         []byte
	CandidateVMID    string
	ExpectedInstance string
	ImageDigest      string
}

func InsertResourceStep(ctx context.Context, tx *sql.Tx, intent ResourceStepIntent) error {
	return store.RequireOne(dbgen.New(tx).InsertResourceStep(ctx, dbgen.InsertResourceStepParams{
		OperationID:         intent.OperationID,
		Action:              intent.Action,
		InputHash:           intent.InputHash,
		Input:               intent.Input,
		Progress:            intent.Progress,
		CandidateResourceID: intent.CandidateVMID,
		ExpectedInstance:    intent.ExpectedInstance,
		ImageDigest:         intent.ImageDigest,
	}))
}
