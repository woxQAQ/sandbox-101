package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// leaseCandidate is a running or paused sandbox with its persisted lease policy.
// Expiration must still pass the original deadline and configuration fence.
type leaseCandidate struct {
	ID       string
	TenantID string
	State    string
	Settings Settings
}

func leaseCandidates(ctx context.Context, query store.TransactionalDB) ([]leaseCandidate, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) ([]leaseCandidate, error) {
		return leaseCandidatesInTx(ctx, tx)
	})
}

func leaseCandidatesInTx(ctx context.Context, tx *sql.Tx) ([]leaseCandidate, error) {
	rows, err := dbgen.New(tx).ListLeaseCandidates(ctx)
	if err != nil {
		return nil, err
	}
	var candidates []leaseCandidate
	for _, row := range rows {
		candidate := leaseCandidate{
			ID:       row.ID,
			TenantID: row.Tenant,
			State:    row.State,
		}
		if candidate.Settings, err = loadSettingsInTx(ctx, tx, row.ID); err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}
	return candidates, nil
}

// RenewActivityLease extends the verified configuration under the caller's
// continuous configuration guard. The original settings are the CAS witness for the renewal.
func RenewActivityLease(ctx context.Context, db store.TransactionalDB, id string, previous Settings) (time.Time, error) {
	next := previous
	next.Deadline = time.Now().UTC().Add(time.Duration(next.TTLSeconds) * time.Second)
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		return replaceSettings(ctx, tx, id, previous, next)
	}); err != nil {
		return time.Time{}, err
	}
	return next.Deadline, nil
}

func (l *Lifecycle) AdmitRenew(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error) {
	var empty workflow.State
	if command.Action != "renew" || command.SandboxID == "" || principal.TenantID == "" || key == "" || len(key) > 256 || (principal.SandboxID != "" && principal.SandboxID != command.SandboxID) {
		return empty, fmt.Errorf("%w: renew requires scoped sandbox and key", errs.ErrInvalid)
	}
	releaseKey := l.tenantIdempotencyLocks.Lock(principal.TenantID, key)
	defer releaseKey()
	previous, found, err := l.identity.Existing(ctx, principal, key, command)
	if err != nil {
		return previous, err
	}
	if found {
		if !workflow.IsTerminal(previous.Status) {
			return previous, fmt.Errorf("%w: renewal operation %s has non-terminal status %q", errs.ErrManualRecovery, previous.ID, previous.Status)
		}
		return previous, nil
	}
	if command.CredentialsVersion != "" {
		return empty, errs.InvalidInput("renew does not accept credentials_version")
	}
	unlock := l.sandboxConfigLocks.Lock(command.SandboxID)
	defer unlock()
	var accepted workflow.State
	if err = store.WithWriteTxIf(ctx, l.store.Database, l.admissionGate.Check, func(tx *sql.Tx) error {
		current, err := ownedRecord(ctx, tx, principal, command.SandboxID)
		if err != nil {
			return err
		}

		settings, err := loadSettingsInTx(ctx, tx, current.ID)
		if err != nil {
			return err
		}
		if _, err = LifecycleFence(ctx, tx, current.ID); !errors.Is(err, sql.ErrNoRows) {
			if err != nil {
				return err
			}
			return fmt.Errorf("%w: renew cannot pass an admitted configuration fence", errs.ErrConflict)
		}
		now := time.Now().UTC()
		next := settings
		switch current.State {
		case "running":
			if settings.Deadline.IsZero() || !now.Before(settings.Deadline) {
				return fmt.Errorf("%w: sandbox lease expired", errs.ErrConflict)
			}
			ttl := command.TTLSeconds
			if ttl == 0 {
				ttl = settings.TTLSeconds
			}
			if ttl < 1 || ttl > int64(l.opts.MaxTTL.Seconds()) {
				return errs.InvalidInput("renew duration exceeds host bound")
			}
			next.TTLSeconds = ttl
			next.Deadline = now.Add(time.Duration(ttl) * time.Second)
		case "paused":
			if settings.PausedUntil.IsZero() || !now.Before(settings.PausedUntil) {
				return fmt.Errorf("%w: paused sandbox lease expired", errs.ErrConflict)
			}
			ttl := command.TTLSeconds
			if ttl == 0 {
				ttl = int64(l.opts.PausedTTL.Seconds())
			}
			if ttl < 1 || ttl > int64(l.opts.PausedTTL.Seconds()) {
				return errs.InvalidInput("paused renew duration exceeds host bound")
			}
			next.PausedUntil = now.Add(time.Duration(ttl) * time.Second)
		default:
			return fmt.Errorf("%w: sandbox state cannot renew", errs.ErrConflict)
		}
		accepted = workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    key,
			Status: "succeeded",
			Result: workflow.Result{
				SandboxID: current.ID,
				VMID:      current.VMID,
			},
		}
		frozen := workflow.CommandRequest(command)
		input := workflow.Encode(struct {
			Sandbox SandboxRecord
			Before  Settings
			After   Settings
		}{current, settings, next})
		operations := workflow.NewRepositoryInTx(tx)
		if err = operations.RecordAdmission(ctx, workflow.Admission{
			ID:         accepted.ID,
			ScopeKind:  "tenant",
			ScopeID:    principal.TenantID,
			Key:        key,
			CallerRole: workflow.CallerRole(principal),
			Request:    frozen,
			Result:     accepted.Result,
		}); err != nil {
			return err
		}
		if err = workflow.InsertPhaseStep(ctx, tx, workflow.PhaseIntent{
			OperationID:         accepted.ID,
			StepKey:             "lease",
			Action:              "renew",
			Input:               input,
			CandidateResourceID: current.ID,
			ExpectedInstance:    current.Instance,
			Status:              "succeeded",
			Phase:               "complete",
		}); err != nil {
			return err
		}
		if err = replaceSettings(ctx, tx, current.ID, settings, next); err != nil {
			return err
		}
		if err = l.fault("renew_before_commit"); err != nil {
			return err
		}
		return l.finalizer.Apply(ctx, tx, workflow.SucceedWithResult(accepted.ID, accepted.Result))
	}); err != nil {
		return empty, err
	}
	return accepted, nil
}

// Reap submits normal durable workflows with the exact observed lease deadline.
// Renewal winning the configuration guard invalidates that expiration intent.
func (l *Lifecycle) Reap(ctx context.Context) error {
	candidates, err := leaseCandidates(ctx, l.store.Database)
	if err != nil {
		return err
	}
	type expiration struct {
		id       string
		tenant   string
		action   string
		deadline time.Time
	}
	var pending []expiration
	now := time.Now().UTC()
	for _, candidate := range candidates {
		deadline := candidate.Settings.Deadline
		action := "release"
		if candidate.State == "paused" {
			deadline = candidate.Settings.PausedUntil
		} else if candidate.Settings.OnExpire == "pause" {
			action = "pause"
		}
		if !deadline.IsZero() && !now.Before(deadline) {
			pending = append(pending, expiration{candidate.ID, candidate.TenantID, action, deadline})
		}
	}
	var failures []error
	for _, item := range pending {
		_, err := l.AdmitLifecycle(ctx, auth.Principal{
			TenantID: item.tenant,
		}, "expire:"+item.id+":"+item.deadline.Format(time.RFC3339Nano), workflow.Intent{
			Action:        item.action,
			SandboxID:     item.id,
			LeaseDeadline: item.deadline,
		})
		if err != nil {
			failures = append(failures, fmt.Errorf("expire %s: %w", item.id, err))
		}
	}
	return errors.Join(failures...)
}
