package workflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow/internal/dbgen"
	"github.com/woxQAQ/haven/types"
)

// ReadPublicationView builds the operation view to freeze from the caller's
// transaction. Implementations must only read from tx and retain no application state.
type ReadPublicationView func(ctx context.Context, tx *sql.Tx, operationID string) (types.Operation, error)

// Transition is a workflow's decision to move a live operation to a terminal
// state. Build one with Succeed, SucceedWithResult or Fail.
type Transition struct {
	operationID string
	kind        transitionKind
	result      Result
}

type transitionKind uint8

const (
	succeedKeepingResult transitionKind = iota + 1
	succeedWithResult
	failWithResult
)

// Succeed freezes the result already accumulated by the live workflow.
func Succeed(operationID string) Transition {
	return Transition{
		operationID: operationID,
		kind:        succeedKeepingResult,
	}
}

// SucceedWithResult records the workflow's final result upon success.
func SucceedWithResult(operationID string, result Result) Transition {
	return Transition{
		operationID: operationID,
		kind:        succeedWithResult,
		result:      result,
	}
}

// Fail records the partial result and diagnostic retained on failure.
func Fail(operationID string, result Result) Transition {
	return Transition{
		operationID: operationID,
		kind:        failWithResult,
		result:      result,
	}
}

// Finalizer records terminal operation state and freezes eligible publication
// views in the workflow's transaction. The workflow owns the transaction commit.
type Finalizer struct {
	readView ReadPublicationView
}

func NewFinalizer(readView ReadPublicationView) *Finalizer {
	return &Finalizer{
		readView: readView,
	}
}

// Apply records all live-to-terminal transitions before freezing eligible views
// in the supplied order. The caller must roll back tx on any error.
func (f *Finalizer) Apply(ctx context.Context, tx *sql.Tx, transitions ...Transition) error {
	repository := NewRepositoryInTx(tx)
	for _, change := range transitions {
		var err error
		switch change.kind {
		case succeedKeepingResult:
			err = repository.MarkSucceeded(ctx, change.operationID)
		case succeedWithResult:
			err = repository.MarkSucceededWithResult(ctx, change.operationID, change.result)
		case failWithResult:
			err = repository.MarkFailedWithResult(ctx, change.operationID, change.result)
		default:
			return fmt.Errorf("%w: invalid terminal transition for operation %q", errs.ErrInvalid, change.operationID)
		}
		if err != nil {
			return err
		}
	}
	for _, change := range transitions {
		if err := f.freeze(ctx, tx, change.operationID); err != nil {
			return err
		}
	}
	return nil
}

func (f *Finalizer) freeze(ctx context.Context, tx *sql.Tx, operationID string) error {
	if f == nil || f.readView == nil {
		return errors.New("publication view reader is required")
	}
	eligible, err := NewRepositoryInTx(tx).PublicationEligible(ctx, operationID)
	if err != nil || !eligible {
		return err
	}
	view, err := f.readView(ctx, tx, operationID)
	if err != nil {
		return err
	}
	return publish(ctx, tx, operationID, view)
}

// Admission fixes an operation's scoped request identity, caller role,
// publication eligibility, and initial result. The role is the structured
// record of who admitted the command; publication eligibility and root history
// visibility read these fields.
type Admission struct {
	ID          string
	ScopeKind   string
	ScopeID     string
	Key         string
	CallerRole  string
	Publishable bool
	Request     Request
	Result      Result
}

// RecordAdmission creates a pending operation with the scoped request and initial result.
// A synchronous workflow completes it in this same transaction after its domain writes.
func (r *Repository) RecordAdmission(ctx context.Context, admission Admission) error {
	kind, err := admission.Request.kind()
	if err != nil {
		return fmt.Errorf("%w: %v", errs.ErrInvalid, err)
	}
	request, err := encodeRequest(admission)
	if err != nil {
		return err
	}
	role := admission.CallerRole
	if admission.Request.Command != nil {
		if role == "" || role == "node" {
			return fmt.Errorf("%w: tenant command admission %s lacks its caller role", errs.ErrInvalid, admission.ID)
		}
	} else if role != "" && admission.ScopeKind != ScopeTenant {
		return fmt.Errorf("%w: node admission cannot carry a caller role", errs.ErrInvalid)
	}
	commandAction := ""
	if admission.Request.Command != nil {
		commandAction = admission.Request.Command.Action
	}
	var publishable int64
	if admission.Publishable || role != "" {
		publishable = 1
	}
	return store.RequireOne(r.queries.InsertOperation(ctx, dbgen.InsertOperationParams{
		ID:            admission.ID,
		ScopeKind:     admission.ScopeKind,
		ScopeID:       admission.ScopeID,
		IdemKey:       admission.Key,
		Action:        admission.Request.Action,
		CommandAction: commandAction,
		RequestKind:   kind,
		CallerRole:    role,
		Publishable:   publishable,
		Request:       request,
		Result:        Encode(admission.Result),
		CreatedAt:     clockNow(),
	}))
}

// MarkPublishable marks a live operation as requiring a frozen publication view
// upon reaching a terminal state.
func (r *Repository) MarkPublishable(ctx context.Context, operationID string) error {
	return store.RequireOne(r.queries.MarkOperationPublishable(ctx, operationID))
}

// PublicationEligible reports whether a terminal operation freezes a business
// view based on the operation's explicit publishable marker or caller role.
func (r *Repository) PublicationEligible(ctx context.Context, operationID string) (bool, error) {
	publishable, err := r.queries.IsOperationPublishable(ctx, operationID)
	if err != nil {
		return false, err
	}
	if publishable != 0 {
		return true, nil
	}
	role, err := r.queries.GetCallerRole(ctx, operationID)
	return role != "", err
}

func (r *Repository) MarkSucceededWithResult(ctx context.Context, operationID string, result Result) error {
	return r.updateResult(ctx, operationID, "succeeded", result)
}

func (r *Repository) MarkSucceeded(ctx context.Context, operationID string) error {
	return store.RequireOne(r.queries.MarkLiveOperationSucceeded(ctx, dbgen.MarkLiveOperationSucceededParams{
		ID:         operationID,
		FinishedAt: clockNow(),
	}))
}

// clockNow stamps the operation clock as UTC RFC3339 with millisecond
// precision; readers parse it with RFC3339Nano.
func clockNow() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}
