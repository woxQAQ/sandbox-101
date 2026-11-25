package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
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
func LoadChildOperation(ctx context.Context, database store.WorkflowDatabase, parent, role string) (ChildOperation, string, error) {
	tx, err := database.BeginTx(ctx, &sql.TxOptions{
		ReadOnly: true,
	})
	if err != nil {
		return ChildOperation{}, "", err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	return LoadChildOperationInTx(ctx, tx, parent, role)
}

func LoadChildOperationInTx(ctx context.Context, tx *sql.Tx, parent, role string) (ChildOperation, string, error) {
	row, err := dbgen.New(tx).GetResourceLink(ctx, dbgen.GetResourceLinkParams{
		ParentOperationID: parent,
		StepKey:           "link:" + role,
	})
	if err != nil {
		return ChildOperation{}, "", err
	}
	if !row.ChildOperationID.Valid || !row.ChildKind.Valid {
		return ChildOperation{}, row.Status, fmt.Errorf("%w: child operation detail missing", errs.ErrManualRecovery)
	}
	child, err := operation.NewInTx(tx).LoadProjectionSource(ctx, row.ChildOperationID.String)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChildOperation{}, row.Status, fmt.Errorf("%w: child operation missing", errs.ErrManualRecovery)
		}
		return ChildOperation{}, row.Status, fmt.Errorf("child operation request unavailable: %w", err)
	}
	childOp := ChildOperation{
		ID:          row.ChildOperationID.String,
		Kind:        row.ChildKind.String,
		RequestHash: operation.Digest(operation.Encode(child.Request)),
		Candidate:   row.CandidateResourceID,
	}
	if operation.Digest(operation.Encode(childOp)) != row.InputHash {
		return childOp, row.Status, fmt.Errorf("child operation checksum changed")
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
		RequestHash: operation.Digest(operation.Encode(request.Request)),
		Candidate:   request.Candidate,
	}
	queries := dbgen.New(tx)
	key := "link:" + target.Role
	if err := store.RequireOne(queries.InsertLinkStep(ctx, dbgen.InsertLinkStepParams{
		OperationID:         target.OperationID,
		StepKey:             key,
		InputHash:           operation.Digest(operation.Encode(childOp)),
		CandidateResourceID: request.Candidate,
		ExpectedInstance:    target.ExpectedInstance,
	})); err != nil {
		return err
	}
	return store.RequireOne(queries.InsertResourceLink(ctx, dbgen.InsertResourceLinkParams{
		ParentOperationID: target.OperationID,
		StepKey:           key,
		ChildOperationID:  childOp.ID,
		ChildKind:         childOp.Kind,
	}))
}

// Complete verifies the original child dependency in the caller's
// transaction. The returned flag reports a write requiring commit/checkpoint.
// It neither runs the child nor commits or checkpoints the store.
func (childOp ChildOperation) Complete(ctx context.Context, tx *sql.Tx, parent, role string) (bool, error) {
	current, status, err := LoadChildOperationInTx(ctx, tx, parent, role)
	if err != nil {
		return false, err
	}
	if !reflect.DeepEqual(current, childOp) {
		return false, fmt.Errorf("child operation changed before completion")
	}
	if operation.IsTerminal(status) {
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
	operations := operation.NewInTx(tx)
	childStatus, err := operations.StepStatus(ctx, childOp.ID, key)
	if err != nil {
		return false, err
	}
	if !operation.IsTerminal(childStatus) {
		return false, errs.ErrInterrupted
	}
	if err = operations.CompletePendingLink(ctx, operation.LinkCompletion{
		OperationID: parent,
		StepKey:     "link:" + role,
		Status:      childStatus,
	}); err != nil {
		return false, err
	}
	return true, nil
}

// ChildOperations coordinates child receipts in the parent's workflow. The parent
// supplies its domain child execution; locks, transactions and HEAD are shared.
type ChildOperations struct {
	store        store.Workflow
	ctx          context.Context
	storeWriteMu execution.Guard
}

func NewChildOperations(state *store.State, storeWriteMu execution.Guard, ctx context.Context) *ChildOperations {
	return &ChildOperations{
		store: store.Workflow{
			Database:   state.Database(),
			Checkpoint: state.Checkpoint,
		},
		ctx:          ctx,
		storeWriteMu: storeWriteMu,
	}
}

func (children *ChildOperations) Complete(parent, role string, childOp ChildOperation) error {
	children.storeWriteMu.Lock()
	defer children.storeWriteMu.Unlock()
	tx, err := children.store.Database.BeginTx(children.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	changed, err := childOp.Complete(children.ctx, tx, parent, role)
	if err != nil || !changed {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return children.store.Checkpoint()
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
