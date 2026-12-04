package workflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow/internal/dbgen"
)

// decodeResult reloads the accumulated workflow result. A NULL blob is the
// zero result of an operation that has not recorded one yet.
func decodeResult(row dbgen.Operation) (Result, error) {
	result, _, err := store.UnmarshalDoc[Result](row.Result)
	return result, err
}

func (r *Repository) readOperation(ctx context.Context, lookup func(*dbgen.Queries) (dbgen.Operation, error)) (ProjectionSource, error) {
	if r.database == nil {
		return readOperation(ctx, r.queries, lookup)
	}
	return store.WithReadTx(ctx, r.database, func(tx *sql.Tx) (ProjectionSource, error) {
		return readOperation(ctx, dbgen.New(tx), lookup)
	})
}

func readOperation(ctx context.Context, q *dbgen.Queries, lookup func(*dbgen.Queries) (dbgen.Operation, error)) (ProjectionSource, error) {
	row, err := lookup(q)
	if err != nil {
		return ProjectionSource{}, err
	}
	result, err := decodeResult(row)
	if err != nil {
		return ProjectionSource{}, fmt.Errorf("read operation %s result: %w", row.ID, err)
	}
	request, err := decodeRequest(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ProjectionSource{}, fmt.Errorf("%w: operation %s has incomplete request", errs.ErrManualRecovery, row.ID)
		}
		return ProjectionSource{}, fmt.Errorf("read operation %s request: %w", row.ID, err)
	}
	wantCommandAction := ""
	if request.Command != nil {
		wantCommandAction = request.Command.Action
	}
	if row.CommandAction != wantCommandAction {
		return ProjectionSource{}, fmt.Errorf("%w: operation %s command action index differs from request", errs.ErrManualRecovery, row.ID)
	}
	return ProjectionSource{
		ID:         row.ID,
		Key:        row.IdemKey,
		ScopeKind:  row.ScopeKind,
		ScopeID:    row.ScopeID,
		Status:     row.Status,
		CallerRole: row.CallerRole,
		Request:    request,
		Result:     result,
	}, nil
}

func (r *Repository) updateResult(ctx context.Context, id, status string, result Result) error {
	finished := ""
	if IsTerminal(status) {
		finished = clockNow()
	}
	return store.RequireOne(r.queries.UpdateLiveResult(ctx, dbgen.UpdateLiveResultParams{
		ID: id,
		NextStatus: sql.NullString{
			String: status,
			Valid:  status != "",
		},
		FinishedAt: finished,
		Result:     Encode(result),
	}))
}
