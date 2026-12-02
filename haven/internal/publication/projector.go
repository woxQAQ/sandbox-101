package publication

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/errs"
	operation "github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/types"
)

// projectOperation builds a business view in the caller's SQLite snapshot.
// Terminal views are frozen before commit; later queries read that publication.
// Diagnostics, HTTP errors and bearer tokens are outside the persisted view.
func Project(ctx context.Context, q *sql.Tx, id string) (types.Operation, error) {
	out, result, err := operation.ProjectionHeader(ctx, q, id)
	if err != nil {
		return out, err
	}
	if !operation.IsTerminal(out.Status) {
		return out, nil
	}
	switch {
	case out.Command.Action == "fork" && out.Status == "succeeded":
		group, err := sandbox.LoadForkInTx(ctx, q, id)
		if err != nil {
			return out, err
		}
		if group.State.Phase != "complete" || group.Status != "succeeded" || group.State.Batch == nil {
			return out, fmt.Errorf("%w: successful fork lacks its completed batch", errs.ErrManualRecovery)
		}
		for _, branch := range group.State.Batch.Branches {
			child, err := operation.LoadTerminalViewInTx(ctx, q, branch.Child.ID)
			if err != nil {
				return out, err
			}
			if child.Status != "succeeded" || child.Result.Sandbox == nil || child.Result.Sandbox.ID != branch.Target.ID || child.Result.Sandbox.TenantID != branch.Target.TenantID {
				return out, fmt.Errorf("%w: fork historical branch delivery changed", errs.ErrManualRecovery)
			}
			out.Result.Sandboxes = append(out.Result.Sandboxes, *child.Result.Sandbox)
			out.ChargeTenantID = child.Result.Sandbox.TenantID
		}
	case out.Command.Action == "checkpoint", out.Command.Action == "delete_checkpoint", out.Command.Action == "build", out.Command.Action == "refill":
		// Scratch and checkpoint source IDs identify resources used by these
		// workflows. Their public result is the template or checkpoint below.
	default:
		for _, sandboxID := range out.IDs {
			view, err := sandbox.LoadSandboxViewInTx(ctx, q, authorization.Principal{
				Root: true,
			}, sandboxID)
			if err == nil {
				if out.Command.Action == "fork" {
					out.Result.Sandboxes = append(out.Result.Sandboxes, view)
				} else {
					out.Result.Sandbox = &view
				}
				out.ChargeTenantID = view.TenantID
			}
			if err != nil && !errors.Is(err, errs.ErrNotFound) {
				return out, err
			}
		}
	}
	if result.CheckpointID != "" && out.Command.Action != "delete_checkpoint" {
		// The published snapshot is the checkpoint view; an unpublished entry
		// has no public projection.
		value, lookup := sandbox.LoadPublishedCheckpointForOperation(ctx, q, id, result.CheckpointID)
		err = lookup
		if err == nil {
			view := value.Public()
			out.Result.Checkpoint = &view
			out.ChargeTenantID = view.TenantID
		} else if !errors.Is(err, sql.ErrNoRows) {
			return out, err
		}
	}
	return out, operation.ValidateDelivery(out)
}
