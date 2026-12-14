package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"maps"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

type configureParams struct {
	principal auth.Principal
	sandboxID string
	request   types.ConfigureSandboxRequest
	prepared  Settings
	guard     *idemGuard
}

// Configure updates env, policy, and credentials_version for a running sandbox.
// It sets fenced=1 before revoking old connections/egress and clears fenced=0
// only after activation succeeds; failures keep the sandbox fenced.
func (s *Service) Configure(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	req types.ConfigureSandboxRequest,
) (types.Sandbox, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Sandbox{}, errs.Fail(auth.ErrForbidden, "sandbox.configure")
	}
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.configure", "configure requires sandbox_id")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	prepared, err := s.prepareSettings(principal, settingsInput{
		Env:                req.Env,
		Policy:             req.Policy,
		CredentialsVersion: req.CredentialsVersion,
	})
	if err != nil {
		return types.Sandbox{}, err
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  idemActionConfigure,
		Request: canonicalConfigureRequest(req),
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.configureLocked(ctx, configureParams{
			principal: principal,
			sandboxID: sandboxID,
			request:   req,
			prepared:  prepared,
			guard:     guard,
		})
	})
}

func (s *Service) configureLocked(ctx context.Context, params configureParams) (types.Sandbox, error) {
	sandboxID := params.sandboxID
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, oldSettings, err := s.loadAuthorizedSandbox(ctx, params.principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State != types.StateRunning || row.VmID == "" {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.configure.not_running",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	if !time.Now().UTC().Before(oldSettings.Deadline) {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.configure.lease_expired", slog.String("sandbox", sandboxID))
	}
	vm, err := s.loadVM(ctx, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}

	// Fence with hard isolation reason before mutating live egress/network state.
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		if err := setSandboxFenceInTx(ctx, tx, row.ID, FenceReasonConfigureFailed); err != nil {
			return err
		}
		params.guard.MarkMutated()
		return nil
	}); err != nil {
		return types.Sandbox{}, err
	}
	if s.connections != nil {
		s.connections.CloseSandboxConnections(row.ID)
	}
	if err := s.revokeEgress(row.ID); err != nil {
		return types.Sandbox{}, err
	}

	nextSettings := oldSettings
	nextSettings.Env = maps.Clone(params.prepared.Env)
	nextSettings.Policy = params.prepared.Policy
	nextSettings.Secrets = maps.Clone(params.prepared.Secrets)
	nextSettings.CredentialsVersion = params.prepared.CredentialsVersion
	nextSettings.ActiveEpoch = s.epoch
	nextSettings.ActiveRevision = oldSettings.ActiveRevision + 1
	nextSettings.FenceReason = ""

	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             vm,
		SandboxID:      row.ID,
		TenantID:       row.TenantID,
		Settings:       nextSettings,
		ActiveRevision: nextSettings.ActiveRevision,
		ResetIdentity:  false,
	})
	if err != nil {
		return types.Sandbox{}, err
	}
	if err := s.persistVMNetwork(ctx, vm.ID, nextSettings.Policy.Mode, directPolicy); err != nil {
		return types.Sandbox{}, err
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxSettings(ctx, dbgen.UpdateSandboxSettingsParams{
			Settings:       store.MarshalDoc(nextSettings),
			Fenced:         0,
			ID:             row.ID,
			ConfigRevision: row.ConfigRevision,
		}))
	}); err != nil {
		return types.Sandbox{}, err
	}
	return s.catalog.Get(ctx, params.principal, row.ID)
}

// Rebind re-applies a running sandbox's saved settings under the current daemon
// epoch without extending its lease deadline. Used after daemon restart or when
// direct network verification detects drift.
func (s *Service) Rebind(ctx context.Context, principal auth.Principal, sandboxID string, expectedRevision int64) (types.Sandbox, error) {
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, oldSettings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State != types.StateRunning || row.VmID == "" ||
		(row.Fenced != 0 && oldSettings.FenceReason != FenceReasonRebindInProgress) {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rebind.invalid_state",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	if expectedRevision > 0 && row.ConfigRevision != expectedRevision {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rebind.revision_changed", slog.String("sandbox", sandboxID))
	}
	if !time.Now().UTC().Before(oldSettings.Deadline) {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rebind.lease_expired", slog.String("sandbox", sandboxID))
	}
	vm, err := s.loadVM(ctx, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}

	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return setSandboxFenceInTx(ctx, tx, row.ID, FenceReasonRebindInProgress)
	}); err != nil {
		return types.Sandbox{}, err
	}
	if s.connections != nil {
		s.connections.CloseSandboxConnections(row.ID)
	}
	if err := s.revokeEgress(row.ID); err != nil {
		return types.Sandbox{}, err
	}

	nextSettings := oldSettings
	nextSettings.ActiveEpoch = s.epoch
	nextSettings.ActiveRevision = oldSettings.ActiveRevision + 1
	nextSettings.FenceReason = ""

	if err := s.applyRebindActivation(ctx, row, vm, nextSettings); err != nil {
		return types.Sandbox{}, err
	}
	return s.catalog.Get(ctx, principal, row.ID)
}

func (s *Service) applyRebindActivation(ctx context.Context, row dbgen.Sandbox, vm VMRecord, nextSettings Settings) error {
	prepared, err := s.prepareActivation(ctx, activationParams{
		VM:             vm,
		SandboxID:      row.ID,
		TenantID:       row.TenantID,
		Settings:       nextSettings,
		ActiveRevision: nextSettings.ActiveRevision,
		ResetIdentity:  false,
	})
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			recCtx, recCancel := detachedRecoveryContext(ctx)
			s.fenceSandbox(recCtx, row.ID, FenceReasonUncertainCapture)
			recCancel()
		}
		return err
	}
	if err := s.fault("rebind.before_release"); err != nil {
		return err
	}
	if err := s.releaseWorkload(ctx, prepared); err != nil {
		recCtx, recCancel := detachedRecoveryContext(ctx)
		s.fenceSandbox(recCtx, row.ID, FenceReasonUncertainCapture)
		recCancel()
		return err
	}
	if err := s.persistVMNetwork(ctx, vm.ID, nextSettings.Policy.Mode, prepared.DirectPolicy); err != nil {
		return err
	}
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxSettings(ctx, dbgen.UpdateSandboxSettingsParams{
			Settings:       store.MarshalDoc(nextSettings),
			Fenced:         0,
			ID:             row.ID,
			ConfigRevision: row.ConfigRevision,
		}))
	})
}
