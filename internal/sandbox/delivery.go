package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/credentials"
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
	authentication   *auth.Authentication
	credentials      *credentials.Store
}

func NewOperationViews(database *store.Database, operations *workflow.Monitor, authentication *auth.Authentication, credentials *credentials.Store) *OperationViews {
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
		status, err := workflow.NewInTx(tx).PublicStatus(ctx, id)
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
func DeliverSandboxToken(ctx context.Context, database *store.Database, credentialStore *credentials.Store, tenantID, sandboxID string) (string, error) {
	return store.WithReadTx(ctx, database, func(tx *sql.Tx) (string, error) {
		return deliverSandboxTokenInTx(ctx, tx, credentialStore, tenantID, sandboxID)
	})
}

// deliverSandboxTokenInTx reads the committed digest in the caller's snapshot
// and verifies the credential file against it.
func deliverSandboxTokenInTx(ctx context.Context, tx *sql.Tx, credentialStore *credentials.Store, tenantID, sandboxID string) (string, error) {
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
	token, err := credentialStore.EnsureSandboxToken(sandboxID, committed)
	if err != nil {
		return "", err
	}
	if credentials.TokenDigest(token) != committed {
		return "", fmt.Errorf("%w: sandbox %s credential file disagrees with its committed digest", errs.ErrManualRecovery, sandboxID)
	}
	return token, nil
}
