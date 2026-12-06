package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// ChildOperation identifies the child admitted for one role in a parent workflow.
type ChildOperation struct {
	ID          string `json:"child_id"`
	Kind        string `json:"kind"`
	RequestHash string `json:"request_hash"`
	Candidate   string `json:"candidate"`
}

// LoadChildOperation verifies the child for the given parent and role and returns
// the status recorded by the parent step.
func LoadChildOperation(ctx context.Context, database store.TransactionalDB, parent, role string) (ChildOperation, string, error) {
	type loaded struct {
		childOp ChildOperation
		status  string
	}
	res, err := store.WithReadTx(ctx, database, func(tx *sql.Tx) (loaded, error) {
		childOp, status, err := LoadChildOperationInTx(ctx, tx, parent, role)
		return loaded{
			childOp: childOp,
			status:  status,
		}, err
	})
	return res.childOp, res.status, err
}

func LoadChildOperationInTx(ctx context.Context, tx *sql.Tx, parent, role string) (ChildOperation, string, error) {
	row, err := dbgen.New(tx).GetResourceLink(ctx, dbgen.GetResourceLinkParams{
		ParentOperationID: parent,
		StepKey:           "link:" + role,
	})
	if err != nil {
		return ChildOperation{}, "", err
	}
	child, err := workflow.NewRepositoryInTx(tx).LoadProjectionSource(ctx, row.ChildOperationID.String)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChildOperation{}, row.Status, fmt.Errorf("%w: child operation missing", errs.ErrManualRecovery)
		}
		return ChildOperation{}, row.Status, fmt.Errorf("child operation request unavailable: %w", err)
	}
	childOp := ChildOperation{
		ID:          row.ChildOperationID.String,
		Kind:        row.ChildKind.String,
		RequestHash: workflow.Digest(workflow.Encode(child.Request)),
		Candidate:   row.CandidateResourceID,
	}
	if workflow.Digest(workflow.Encode(childOp)) != row.InputHash {
		return childOp, row.Status, fmt.Errorf("%w: child operation checksum changed", errs.ErrManualRecovery)
	}
	return childOp, row.Status, nil
}

// ChildOperationParent identifies the parent step that records the child operation.
type ChildOperationParent struct {
	OperationID      string
	Role             string
	ExpectedInstance string
}

func RegisterChildOperation(ctx context.Context, tx *sql.Tx, target ChildOperationParent, request ResourceAdmission) error {
	childOp := ChildOperation{
		ID:          request.Child.ID,
		Kind:        request.Kind,
		RequestHash: workflow.Digest(workflow.Encode(request.Request)),
		Candidate:   request.Candidate,
	}
	// The link step itself carries the child identity; the child-to-parent
	// reverse index lives on the same row.
	key := "link:" + target.Role
	return store.RequireOne(dbgen.New(tx).InsertLinkStep(ctx, dbgen.InsertLinkStepParams{
		OperationID:         target.OperationID,
		StepKey:             key,
		InputHash:           workflow.Digest(workflow.Encode(childOp)),
		CandidateResourceID: request.Candidate,
		ExpectedInstance:    target.ExpectedInstance,
		ChildOperationID: sql.NullString{
			String: childOp.ID,
			Valid:  true,
		},
		ChildKind: sql.NullString{
			String: childOp.Kind,
			Valid:  true,
		},
	}))
}

// Complete verifies the original child dependency in the caller's
// transaction. The returned flag reports a write requiring commit.
func (childOp ChildOperation) Complete(ctx context.Context, tx *sql.Tx, parent, role string) (bool, error) {
	current, status, err := LoadChildOperationInTx(ctx, tx, parent, role)
	if err != nil {
		return false, err
	}
	if !reflect.DeepEqual(current, childOp) {
		return false, fmt.Errorf("child operation changed before completion")
	}
	if workflow.IsTerminal(status) {
		return false, nil
	}
	key := map[string]string{
		"cold_start":      "resource",
		"release":         "resource",
		"clone":           "resource",
		"restore":         "resource",
		"lifecycle":       "lifecycle",
		"capture_discard": "capture_discard",
		"capture_cleanup": "capture_cleanup",
		"capture":         "capture",
		"snapshot_delete": "snapshot_delete",
		"discard":         "discard",
		"stop":            "stop",
	}[childOp.Kind]
	if key == "" {
		return false, fmt.Errorf("unsupported child operation kind %q", childOp.Kind)
	}
	operations := workflow.NewRepositoryInTx(tx)
	childStatus, err := operations.StepStatus(ctx, childOp.ID, key)
	if err != nil {
		return false, err
	}
	if !workflow.IsTerminal(childStatus) {
		return false, errs.ErrInterrupted
	}
	if err = operations.CompletePendingLink(ctx, workflow.LinkCompletion{
		OperationID: parent,
		StepKey:     "link:" + role,
		Status:      childStatus,
	}); err != nil {
		return false, err
	}
	return true, nil
}

// ChildOperations coordinates child receipts in the parent's workflow. The parent
// supplies its domain child execution; transactions are serialized through store.
type ChildOperations struct {
	store store.Handle
	ctx   context.Context
}

func NewChildOperations(ctx context.Context, state *store.State) *ChildOperations {
	return &ChildOperations{
		store: state.Handle(),
		ctx:   ctx,
	}
}

func (children *ChildOperations) Complete(parent, role string, childOp ChildOperation) error {
	return store.WithWriteTx(children.ctx, children.store.Database, func(tx *sql.Tx) error {
		_, err := childOp.Complete(children.ctx, tx, parent, role)
		return err
	})
}

func (children *ChildOperations) Run(parent, role string, run func(ChildOperation) error) (ChildOperation, error) {
	childOp, status, err := LoadChildOperation(children.ctx, children.store.Database, parent, role)
	if err != nil {
		return childOp, err
	}
	if status == "failed" {
		return childOp, fmt.Errorf("%w: retained lifecycle resource failed", errs.ErrConflict)
	}
	if status == "succeeded" {
		return childOp, nil
	}
	runErr := run(childOp)
	if errors.Is(runErr, errs.ErrInterrupted) {
		return childOp, runErr
	}
	if err = children.Complete(parent, role, childOp); err != nil {
		return childOp, errors.Join(err, runErr)
	}
	_, status, err = LoadChildOperation(children.ctx, children.store.Database, parent, role)
	if err != nil {
		return childOp, err
	}
	if status != "succeeded" {
		return childOp, fmt.Errorf("%w: retained lifecycle resource failed", errs.ErrConflict)
	}
	return childOp, nil
}
