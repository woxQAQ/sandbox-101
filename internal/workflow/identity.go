package workflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow/internal/dbgen"
	"github.com/woxQAQ/haven/types"
)

const ScopeTenant = "tenant"

// Scope keeps an operation's durable authorization kind and identity together.
// The caller must still establish authority before querying that scope.
type Scope struct {
	Kind string
	ID   string
}

// CallerRole derives the durable caller role frozen with an admission. The
// structured role replaces the former request MAC: root history visibility and
// sandbox capability confinement read this field instead of a signature.
func CallerRole(principal authorization.Principal) string {
	switch {
	case principal.Root:
		return "root"
	case principal.SandboxID != "":
		return "sandbox"
	default:
		return "tenant"
	}
}

func (r *Repository) StepTarget(ctx context.Context, id, key, hash string) (candidate, expected string, err error) {
	row, err := r.queries.GetStepTarget(ctx, dbgen.GetStepTargetParams{
		OperationID: id,
		StepKey:     key,
		InputHash:   hash,
	})
	return row.CandidateResourceID, row.ExpectedInstance, err
}

func (r *Repository) LiveResult(ctx context.Context, id string) (Result, error) {
	status, result, err := r.StatusAndResult(ctx, id)
	if err == nil && IsTerminal(status) {
		return Result{}, sql.ErrNoRows
	}
	return result, err
}

func (r *Repository) ReplaceLiveResult(ctx context.Context, id string, result Result) error {
	return r.updateResult(ctx, id, "", result)
}

// RetryIdentity authorizes idempotent replay matching for tenant commands.
// It compares the frozen request document and caller role against the
// incoming retry. The credential version and injection descriptors identify
// credentials in a public command. Matching requires no credential store lookup.
type RetryIdentity struct {
	repository       *Repository
	operationMonitor *Monitor
}

func NewRetryIdentity(repository *Repository, operations *Monitor) *RetryIdentity {
	return &RetryIdentity{
		repository:       repository,
		operationMonitor: operations,
	}
}

// Existing matches an occupied key against the raw submission. For an unused key,
// it validates credential values before the caller can sanitize or admit the command.
func (ci *RetryIdentity) Existing(ctx context.Context, principal authorization.Principal, key string, command Intent) (State, bool, error) {
	id, err := ci.repository.OperationIDByTenantKey(ctx, principal.TenantID, key)
	if errors.Is(err, sql.ErrNoRows) {
		return State{}, false, command.ValidateCredentialValues()
	}
	if err != nil {
		return State{}, false, err
	}
	accepted, err := ci.operationMonitor.Get(ctx, principal, id)
	if err != nil {
		return accepted, true, err
	}
	source, err := ci.repository.LoadProjectionSource(ctx, id)
	if err != nil {
		return accepted, true, err
	}
	if err = matchRetry(source, principal, command); err != nil {
		return accepted, true, err
	}
	return accepted, true, nil
}

// matchRetry compares the frozen admission with the incoming retry. The
// frozen command carries no secret values, so equality covers the business
// parameters, the credential version and the injection descriptors. Workflows
// that normalize the admitted command (source-policy inheritance, owner
// completion) freeze the submitted copy alongside it, and the retry compares
// that raw identity.
func matchRetry(source ProjectionSource, principal authorization.Principal, command Intent) error {
	frozen := source.Request.Submitted
	if frozen == nil {
		frozen = source.Request.Command
	}
	// Resource-backed commands also have a physical action (for example clone).
	// Compare the public command as submitted, including any inline value on the retry.
	if frozen == nil || !frozen.equal(command) {
		return fmt.Errorf("%w: idempotency key has different parameters", errs.ErrConflict)
	}
	if source.CallerRole != CallerRole(principal) {
		return fmt.Errorf("%w: idempotency key has different parameters", errs.ErrConflict)
	}
	return nil
}

// AcceptedCommand projects the original tenant command, including commands served by provisioning.
func AcceptedCommand(request Request) (types.Command, error) {
	c := request.Command
	if c == nil {
		return types.Command{}, fmt.Errorf("%w: public operation lacks accepted command", errs.ErrManualRecovery)
	}
	command := types.Command{
		Action:             c.Action,
		SandboxID:          c.SandboxID,
		CheckpointID:       c.CheckpointID,
		Image:              c.Image,
		Shape:              c.Shape,
		SnapshotID:         c.SnapshotID,
		Warmup:             c.Warmup,
		TTLSeconds:         c.TTLSeconds,
		OnExpire:           c.OnExpire,
		AutoRenew:          c.AutoRenew,
		LeaseDeadline:      c.LeaseDeadline,
		Env:                c.Env,
		Policy:             c.Policy,
		Count:              c.Count,
		CredentialsVersion: c.CredentialsVersion,
	}
	if command.Action == "" {
		return command, fmt.Errorf("%w: public operation lacks accepted command", errs.ErrManualRecovery)
	}
	// Checkpoint deletion is stored as "checkpoint_delete" and published as
	// "delete_checkpoint"; the reverse translation lives in the API delete-checkpoint route.
	if command.Action == "checkpoint_delete" {
		command.Action = "delete_checkpoint"
	}
	return command, nil
}
