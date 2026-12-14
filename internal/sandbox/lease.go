package sandbox

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Renew extends a running or paused sandbox lease and increments config_revision
// without disturbing active data-plane connections or egress bindings.
func (s *Service) Renew(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	req types.RenewSandboxRequest,
) (types.Sandbox, error) {
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.renew", "renew requires sandbox_id")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	scopeID := principal.TenantID
	if principal.SandboxID != "" {
		scopeID = principal.SandboxID
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: scopeID,
		Key:     key,
		Action:  idemActionRenew,
		Request: req,
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.renewLocked(ctx, principal, sandboxID, req.TTLSeconds, false, guard)
	})
}

// SetLeaseTimeout resets a running or paused sandbox lease deadline to now + ttlSeconds
// (allowing shortening as well as extension within host bounds) for adapters such as E2B.
func (s *Service) SetLeaseTimeout(
	ctx context.Context,
	principal auth.Principal,
	sandboxID string,
	ttlSeconds int64,
) (types.Sandbox, error) {
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.set_timeout", "sandbox_id is required")
	}
	if ttlSeconds < 1 {
		return types.Sandbox{}, errs.InvalidInput("sandbox.set_timeout", "timeout must be positive")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()
	return s.renewLocked(ctx, principal, sandboxID, ttlSeconds, true, &idemGuard{})
}

func (s *Service) renewLocked(
	ctx context.Context,
	principal auth.Principal,
	sandboxID string,
	ttlSeconds int64,
	allowShorten bool,
	guard *idemGuard,
) (types.Sandbox, error) {
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.Fenced != 0 {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.renew.fenced", slog.String("sandbox", row.ID))
	}
	nextSettings, err := s.computeRenewedSettings(row, settings, ttlSeconds, allowShorten, time.Now().UTC())
	if err != nil {
		return types.Sandbox{}, err
	}

	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		if err := store.RequireOne(dbgen.New(tx).UpdateSandboxSettings(ctx, dbgen.UpdateSandboxSettingsParams{
			Settings:       store.MarshalDoc(nextSettings),
			Fenced:         0,
			ID:             row.ID,
			ConfigRevision: row.ConfigRevision,
		})); err != nil {
			return err
		}
		guard.MarkMutated()
		return nil
	}); err != nil {
		return types.Sandbox{}, err
	}
	return s.catalog.Get(ctx, principal, row.ID)
}

func (s *Service) computeRenewedSettings(
	row dbgen.Sandbox,
	settings Settings,
	ttlSeconds int64,
	allowShorten bool,
	now time.Time,
) (Settings, error) {
	switch row.State {
	case types.StateRunning:
		if !now.Before(settings.Deadline) {
			return Settings{}, errs.Fail(ErrConflict, "sandbox.renew.lease_expired", slog.String("sandbox", row.ID))
		}
		ttl := ttlSeconds
		if ttl == 0 {
			ttl = settings.TTLSeconds
		}
		if ttl < 1 || ttl > int64(s.maxTTL.Seconds()) {
			return Settings{}, errs.InvalidInput("sandbox.renew", "lease duration exceeds host bound")
		}
		settings.TTLSeconds = ttl
		if next := now.Add(time.Duration(ttl) * time.Second); allowShorten || next.After(settings.Deadline) {
			settings.Deadline = next
		}
		return settings, nil
	case types.StatePaused:
		if !now.Before(settings.PausedUntil) {
			return Settings{}, errs.Fail(ErrConflict, "sandbox.renew.paused_expired", slog.String("sandbox", row.ID))
		}
		ttl := ttlSeconds
		if ttl == 0 {
			ttl = int64(s.pausedTTL.Seconds())
		}
		if ttl < 1 || ttl > int64(s.pausedTTL.Seconds()) {
			return Settings{}, errs.InvalidInput("sandbox.renew", "paused lease duration exceeds host bound")
		}
		if next := now.Add(time.Duration(ttl) * time.Second); allowShorten || next.After(settings.PausedUntil) {
			settings.PausedUntil = next
		}
		return settings, nil
	default:
		return Settings{}, errs.Fail(ErrConflict, "sandbox.renew.invalid_state",
			slog.String("sandbox", row.ID),
			slog.String("state", row.State),
		)
	}
}

// RenewActivityLease advances a running sandbox's deadline on data-plane admission
// when auto_renew is enabled, incrementing config_revision while preserving ActiveRevision.
// Caller must hold ConfigLocks.Lock(sandboxID).
func (s *Service) RenewActivityLease(ctx context.Context, sandboxID string, expectedRevision int64, settings Settings) (time.Time, error) {
	if !settings.AutoRenew {
		return settings.Deadline, nil
	}
	next := time.Now().UTC().Add(time.Duration(settings.TTLSeconds) * time.Second)
	if next.After(settings.Deadline) {
		settings.Deadline = next
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxSettings(ctx, dbgen.UpdateSandboxSettingsParams{
			Settings:       store.MarshalDoc(settings),
			Fenced:         0,
			ID:             sandboxID,
			ConfigRevision: expectedRevision,
		}))
	}); err != nil {
		return time.Time{}, err
	}
	return settings.Deadline, nil
}
