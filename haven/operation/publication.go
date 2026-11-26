package operation

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"slices"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/operation/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/types"
)

// Publication is the frozen terminal delivery: the exact view served to later
// reads, plus the hash that reverifies it. Transport fields and bearer tokens
// are added at delivery time and never enter this document.
type Publication struct {
	ResponseHash   string          `json:"response_hash"`
	ChargeTenantID string          `json:"charge_tenant_id,omitempty"`
	View           types.Operation `json:"view"`
}

// publish freezes the terminal view on the operation row before the terminal
// transaction commits. The accepted command and ordered result identities
// already belong to the operation.
func publish(ctx context.Context, tx *sql.Tx, id string, view types.Operation) error {
	q := dbgen.New(tx)
	view.Result.Tokens = nil
	view.Error = nil
	doc := Publication{
		ResponseHash:   Digest(Encode(view)),
		ChargeTenantID: view.ChargeTenantID,
		View:           view,
	}
	if err := store.RequireOne(q.FreezePublication(ctx, dbgen.FreezePublicationParams{
		ID:          id,
		Publication: Encode(doc),
	})); err != nil {
		return err
	}
	_, err := LoadTerminalViewInTx(ctx, tx, id)
	return err
}

// ProjectionHeader reads the accepted command and result in the caller's
// snapshot. Completed domain views are added by the publication coordinator.
func ProjectionHeader(ctx context.Context, query *sql.Tx, id string) (types.Operation, Result, error) {
	var out types.Operation
	var result Result
	repository := NewInTx(query)
	source, err := repository.LoadProjectionSource(ctx, id)
	if err != nil {
		return out, result, err
	}
	out.ID, out.Key, out.TenantID, out.Status = source.ID, source.Key, source.ScopeID, source.Status
	if source.ScopeKind != ScopeTenant {
		return out, result, fmt.Errorf("%w: operation not found", errs.ErrNotFound)
	}
	command, err := AcceptedCommand(source.Request)
	if err != nil {
		return out, result, err
	}
	out.Command = command
	result = source.Result
	out.CreatedAt, out.FinishedAt, err = repository.Times(ctx, id)
	if err != nil {
		return out, result, err
	}
	out.SnapshotID = result.SnapshotID
	out.IDs = append([]string(nil), result.SandboxIDs...)
	if len(out.IDs) == 0 && result.SandboxID != "" {
		out.IDs = []string{
			result.SandboxID,
		}
	}
	out.Result.OperationID = id
	out.Step = "pending"
	switch out.Status {
	case "succeeded":
		out.Step = "done"
	case "failed":
		out.Step = "failed"
	}
	return out, result, nil
}

// ValidateDelivery checks the object promised by a successful business action
// using only the frozen view. Failed operations may carry partial results.
func ValidateDelivery(view types.Operation) error {
	if view.Status != "succeeded" {
		return nil
	}
	switch view.Command.Action {
	case "claim", "fork_branch", "renew", "configure", "pause", "resume", "rollback", "release":
		if len(view.IDs) != 1 || view.Result.Sandbox == nil || view.Result.Sandbox.ID != view.IDs[0] {
			return fmt.Errorf("%w: missing sandbox delivery for %s", errs.ErrManualRecovery, view.ID)
		}
	case "fork":
		if len(view.IDs) == 0 || len(view.Result.Sandboxes) != len(view.IDs) {
			return fmt.Errorf("%w: incomplete fork delivery for %s", errs.ErrManualRecovery, view.ID)
		}
		for index, id := range view.IDs {
			if view.Result.Sandboxes[index].ID != id {
				return fmt.Errorf("%w: fork delivery order changed for %s", errs.ErrManualRecovery, view.ID)
			}
		}
	case "checkpoint":
		if view.Result.Checkpoint == nil {
			return fmt.Errorf("%w: missing checkpoint delivery for %s", errs.ErrManualRecovery, view.ID)
		}
	case "template_put", "template_build", "refill":
		if view.Result.Template == nil {
			return fmt.Errorf("%w: missing template delivery for %s", errs.ErrManualRecovery, view.ID)
		}
	}
	return nil
}

// LoadTerminalView reads the original delivery. It never rebuilds a terminal
// view from current resources and rejects persisted transport fields or tokens.
func LoadTerminalView(ctx context.Context, query store.TransactionalDB, id string) (types.Operation, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (types.Operation, error) {
		return LoadTerminalViewInTx(ctx, tx, id)
	})
}

func LoadTerminalViewInTx(ctx context.Context, tx *sql.Tx, id string) (types.Operation, error) {
	q := dbgen.New(tx)
	blob, err := q.GetPublication(ctx, id)
	if err != nil {
		return types.Operation{}, err
	}
	doc, present, err := store.UnmarshalDoc[Publication](blob)
	if err != nil {
		return types.Operation{}, err
	}
	if !present {
		return types.Operation{}, sql.ErrNoRows
	}
	view := doc.View
	if view.Error != nil || view.Result.Tokens != nil {
		return view, fmt.Errorf("%w: frozen delivery carries transport fields", errs.ErrManualRecovery)
	}
	if !IsTerminal(view.Status) || Digest(Encode(view)) != doc.ResponseHash {
		return view, fmt.Errorf("%w: frozen delivery differs from accepted operation %s", errs.ErrManualRecovery, id)
	}
	if err = ValidateDelivery(view); err != nil {
		return view, err
	}
	// The frozen delivery must still agree with the frozen admission: the
	// request and the publication were written by different transactions.
	header, result, err := ProjectionHeader(ctx, tx, id)
	if err != nil {
		return view, err
	}
	if view.ID != header.ID || view.Key != header.Key || view.TenantID != header.TenantID ||
		view.Status != header.Status || view.Step != header.Step || view.SnapshotID != header.SnapshotID ||
		!view.CreatedAt.Equal(header.CreatedAt) || !view.FinishedAt.Equal(header.FinishedAt) ||
		!slices.Equal(view.IDs, header.IDs) || !bytes.Equal(Encode(view.Command), Encode(header.Command)) {
		return view, fmt.Errorf("%w: frozen delivery no longer matches accepted operation %s", errs.ErrManualRecovery, id)
	}
	if c := view.Result.Checkpoint; c != nil && c.ID != result.CheckpointID {
		return view, fmt.Errorf("frozen checkpoint identity changed")
	}
	if t := view.Result.Template; t != nil && t.ID != result.TemplateID {
		return view, fmt.Errorf("frozen template identity changed")
	}
	return view, nil
}

// ValidateHistory checks accepted requests, including private work that can resume without a publication.
func ValidateHistory(ctx context.Context, database store.TransactionalDB) error {
	tx, err := database.BeginTx(ctx, &sql.TxOptions{
		ReadOnly: true,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	q := dbgen.New(tx)
	missing, err := q.CountMissingPublications(ctx)
	if err != nil {
		return err
	}
	if missing != 0 {
		return fmt.Errorf("terminal public operation lacks frozen result")
	}
	unpublished, err := q.ListUnpublishedOperations(ctx)
	if err != nil {
		return err
	}
	for _, row := range unpublished {
		request, present, decErr := store.UnmarshalDoc[Request](row.Request)
		if decErr != nil {
			return fmt.Errorf("invalid request for %s: %w", row.ID, decErr)
		}
		if !present {
			return fmt.Errorf("invalid request for %s: missing document", row.ID)
		}
		if _, err = request.kind(); err != nil {
			return fmt.Errorf("invalid request for %s: %w", row.ID, err)
		}
	}
	ids, err := q.ListPublicationIDs(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, err = LoadTerminalViewInTx(ctx, tx, id); err != nil {
			return err
		}
	}
	return nil
}

func (r *Repository) RecoverySteps(ctx context.Context) ([]Step, error) {
	rows, err := r.queries.ListStepsForRecovery(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Step, 0, len(rows))
	for _, row := range rows {
		out = append(out, Step{
			OperationID:      row.OperationID,
			Key:              row.StepKey,
			Action:           row.Action,
			Status:           row.Status,
			Hash:             row.InputHash,
			Candidate:        row.CandidateResourceID,
			ExpectedInstance: row.ExpectedInstance,
			Input:            row.Input,
		})
	}
	return out, nil
}

func (r *Repository) StatusAndResult(ctx context.Context, id string) (string, Result, error) {
	row, err := r.LoadProjectionSource(ctx, id)
	return row.Status, row.Result, err
}
