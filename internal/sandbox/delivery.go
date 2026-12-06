package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// OperationViews reads operation status and results within the caller's authority.
type OperationViews struct {
	database         *store.Database
	operationMonitor *workflow.Monitor
	authentication   *auth.Authenticator
	credentials      *store.CredentialStore
}

func newOperationViews(database *store.Database, operations *workflow.Monitor, authentication *auth.Authenticator, credentials *store.CredentialStore) *OperationViews {
	return &OperationViews{
		database:         database,
		operationMonitor: operations,
		authentication:   authentication,
		credentials:      credentials,
	}
}

// Get returns the operation view authorized for principal. It reads the status and
// any frozen terminal result in one snapshot and derives sandbox tokens on read.
func (v *OperationViews) Get(ctx context.Context, principal auth.Principal, id string) (types.Operation, error) {
	if _, err := v.operationMonitor.Get(ctx, principal, id); err != nil {
		return types.Operation{}, err
	}
	return store.WithReadTx(ctx, v.database, func(tx *sql.Tx) (types.Operation, error) {
		status, err := workflow.NewRepositoryInTx(tx).PublicStatus(ctx, id)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return types.Operation{}, fmt.Errorf("%w: operation not found", errs.ErrNotFound)
			}
			return types.Operation{}, err
		}
		var out types.Operation
		if status != "succeeded" && status != "failed" {
			out, _, err = workflow.ProjectionHeader(ctx, tx, id)
		} else {
			out, err = workflow.LoadTerminalViewInTx(ctx, tx, id)
			if errors.Is(err, sql.ErrNoRows) {
				return out, fmt.Errorf("%w: public terminal result is missing", errs.ErrManualRecovery)
			}
		}
		if err != nil {
			return out, err
		}
		if principal.SandboxID != "" && (out.Command.SandboxID != principal.SandboxID || (out.Command.Action != "renew" && out.Command.Action != "release")) {
			return types.Operation{}, fmt.Errorf("%w: operation not found", errs.ErrNotFound)
		}
		if out.ID != id || out.Status != status {
			return out, fmt.Errorf("%w: public result identity changed", errs.ErrManualRecovery)
		}
		if out.Status == "succeeded" {
			sandboxes := out.Result.Sandboxes
			if out.Result.Sandbox != nil {
				sandboxes = append(append([]types.Sandbox(nil), sandboxes...), *out.Result.Sandbox)
			}
			for _, sandbox := range sandboxes {
				if sandbox.State == "terminated" {
					continue
				}
				token, err := deliverSandboxTokenInTx(ctx, tx, v.credentials, sandbox.TenantID, sandbox.ID)
				if err != nil {
					return types.Operation{}, err
				}
				if out.Result.Tokens == nil {
					out.Result.Tokens = make(map[string]string)
				}
				out.Result.Tokens[sandbox.ID] = token
			}
		}
		return out, nil
	})
}

// DeliverSandboxToken returns the private credential token for one delivered
// sandbox after verifying the file against the committed digest. A missing or
// replaced file is manual recovery, never a re-issued value.
func DeliverSandboxToken(ctx context.Context, database *store.Database, credentialStore *store.CredentialStore, tenantID, sandboxID string) (string, error) {
	return store.WithReadTx(ctx, database, func(tx *sql.Tx) (string, error) {
		return deliverSandboxTokenInTx(ctx, tx, credentialStore, tenantID, sandboxID)
	})
}

// deliverSandboxTokenInTx reads the committed digest in the caller's snapshot
// and verifies the credential file against it without creating a replacement.
func deliverSandboxTokenInTx(ctx context.Context, tx *sql.Tx, credentialStore *store.CredentialStore, tenantID, sandboxID string) (string, error) {
	committed, err := dbgen.New(tx).GetSandboxTokenDigest(ctx, dbgen.GetSandboxTokenDigestParams{
		ID:     sandboxID,
		Tenant: tenantID,
	})
	if err != nil {
		return "", err
	}
	if committed == "" {
		return "", fmt.Errorf("%w: sandbox %s has no committed token", errs.ErrManualRecovery, sandboxID)
	}
	token, err := credentialStore.ReadSandboxToken(sandboxID)
	if err != nil {
		return "", fmt.Errorf("%w: sandbox %s committed token unreadable: %v", errs.ErrManualRecovery, sandboxID, err)
	}
	if auth.TokenDigest(token) != committed {
		return "", fmt.Errorf("%w: sandbox %s credential file disagrees with its committed digest", errs.ErrManualRecovery, sandboxID)
	}
	return token, nil
}

// ProjectOperation builds a business view in the caller's SQLite snapshot.
// Terminal views are frozen before commit; later queries read that publication.
// Diagnostics, HTTP errors and bearer tokens are outside the persisted view.
func ProjectOperation(ctx context.Context, q *sql.Tx, id string) (types.Operation, error) {
	out, result, err := workflow.ProjectionHeader(ctx, q, id)
	if err != nil {
		return out, err
	}
	if !workflow.IsTerminal(out.Status) {
		return out, nil
	}
	switch {
	case out.Command.Action == "fork" && out.Status == "succeeded":
		group, err := LoadForkInTx(ctx, q, id)
		if err != nil {
			return out, err
		}
		if group.State.Phase != "complete" || group.Status != "succeeded" || group.State.Batch == nil {
			return out, fmt.Errorf("%w: successful fork lacks its completed batch", errs.ErrManualRecovery)
		}
		for _, branch := range group.State.Batch.Branches {
			child, err := workflow.LoadTerminalViewInTx(ctx, q, branch.Child.ID)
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
			view, err := loadSandboxViewInTx(ctx, q, auth.Principal{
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
		value, lookup := loadPublishedCheckpointForOperation(ctx, q, id, result.CheckpointID)
		err = lookup
		if err == nil {
			view := value.Public()
			out.Result.Checkpoint = &view
			out.ChargeTenantID = view.TenantID
		} else if !errors.Is(err, sql.ErrNoRows) {
			return out, err
		}
	}
	return out, workflow.ValidateDelivery(out)
}
