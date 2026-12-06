package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// SnapshotUserCounter counts external (e.g., warm-pool) references keeping a
// snapshot alive in the caller's transaction.
type SnapshotUserCounter func(ctx context.Context, db store.DBTX, tenantID, snapshotID string) (int64, error)

// SnapshotDeletion coordinates one immutable deletion intent and its retained
// responsibility. The shared execution and persistence owners outlive this service.
type SnapshotDeletion struct {
	store               store.Handle
	proofs              SnapshotProofs
	externalUsers       SnapshotUserCounter
	ctx                 context.Context
	snapshotDeleteLocks workflow.KeyedLocks[string]
	lifetime            *workflow.Lifetime
	dispatcher          *workflow.Dispatcher
	faultPoint          func(string) error
}

type SnapshotDeletionDependencies struct {
	Proofs        SnapshotProofs
	Lifetime      *workflow.Lifetime
	Dispatcher    *workflow.Dispatcher
	ExternalUsers SnapshotUserCounter
}

// SnapshotDeletionOptions configures optional test fault injection for SnapshotDeletion.
type SnapshotDeletionOptions struct {
	Fault func(string) error
}

func NewSnapshotDeletion(state *store.State, dependencies SnapshotDeletionDependencies, options SnapshotDeletionOptions) *SnapshotDeletion {
	if dependencies.ExternalUsers == nil {
		panic("haven/machine: NewSnapshotDeletion requires ExternalUsers")
	}
	return &SnapshotDeletion{
		store:         state.Handle(),
		proofs:        dependencies.Proofs,
		externalUsers: dependencies.ExternalUsers,
		ctx:           dependencies.Dispatcher.Context(),
		lifetime:      dependencies.Lifetime,
		dispatcher:    dependencies.Dispatcher,
		faultPoint:    options.Fault,
	}
}

func (sd *SnapshotDeletion) fault(point string) error {
	if sd.faultPoint != nil {
		return sd.faultPoint(point)
	}
	return nil
}

func (sd *SnapshotDeletion) Resume(id string) (bool, error) {
	if sd.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume snapshot deletion", errs.ErrManualRecovery)
	}
	step, err := LoadSnapshotDelete(sd.ctx, sd.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	unlock := sd.snapshotDeleteLocks.Lock(step.Input.Request.SnapshotID)
	defer unlock()
	step, err = LoadSnapshotDelete(sd.ctx, sd.store.Database, id)
	if err != nil {
		return true, err
	}
	return true, sd.runSnapshotDelete(step)
}

func ValidateSnapshotDelete(ctx context.Context, database store.DBTX, id string) error {
	_, err := LoadSnapshotDelete(ctx, database, id)
	return err
}

type SnapshotDeleteRequest struct {
	TenantID   string `json:"tenant_id"`
	Key        string `json:"key"`
	SnapshotID string `json:"snapshot_id"`
}

// SnapshotDeleteInput freezes the admitted deletion request and verified snapshot provenance.
type SnapshotDeleteInput struct {
	Request SnapshotDeleteRequest
	Source  SnapshotSource
}

type SnapshotDeleteStep struct {
	OperationID string
	Hash        string
	Status      string
	Phase       string
	Input       SnapshotDeleteInput
}

func LoadSnapshotDelete(ctx context.Context, q store.DBTX, id string) (SnapshotDeleteStep, error) {
	step := SnapshotDeleteStep{
		OperationID: id,
	}
	record, err := dbgen.New(q).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "snapshot_delete",
	})
	if err != nil {
		record = dbgen.GetStepRow{}
	}
	payload := record.Input
	action, candidate, expected := record.Action, record.CandidateResourceID, record.ExpectedInstance
	step.Hash, step.Status = record.InputHash, record.Status
	if err != nil {
		return step, err
	}
	if workflow.Digest(payload) != step.Hash {
		return step, fmt.Errorf("snapshot delete input checksum changed")
	}
	if err = json.Unmarshal(payload, &step.Input); err != nil {
		return step, err
	}
	step.Phase = record.Phase.String
	if action != "snapshot_delete" || expected != "" || candidate != step.Input.Request.SnapshotID || candidate != step.Input.Source.Snapshot.ID {
		return step, fmt.Errorf("snapshot delete frozen identity changed")
	}
	return step, nil
}
