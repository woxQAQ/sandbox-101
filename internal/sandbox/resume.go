package sandbox

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Resume restores a paused sandbox on a fresh VM and releases its suspension reference.
func (s *Service) Resume(ctx context.Context, principal auth.Principal, key, sandboxID string) (types.Sandbox, error) {
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.resume", "resume requires sandbox_id")
	}
	if principal.SandboxID != "" && principal.SandboxID != sandboxID {
		return types.Sandbox{}, errs.Fail(auth.ErrForbidden, "sandbox.resume", slog.String("sandbox", sandboxID))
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
		Action:  idemActionResume,
		Request: struct {
			SandboxID string `json:"sandbox_id"`
		}{sandboxID},
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.resumeLocked(ctx, principal, sandboxID, guard)
	})
}

type resumeTarget struct {
	release  func()
	row      dbgen.Sandbox
	settings Settings
	snap     dbgen.Snapshot
	manifest SnapshotManifest
}

type replacementVMParams struct {
	row      dbgen.Sandbox
	snap     dbgen.Snapshot
	manifest SnapshotManifest
	guard    *idemGuard
}

type resumeCommitParams struct {
	sandboxID string
	vm        VMRecord
	policy    *host.NetworkPolicy
	settings  Settings
	snap      dbgen.Snapshot
}

func (s *Service) resumeLocked(ctx context.Context, principal auth.Principal, sandboxID string, guard *idemGuard) (types.Sandbox, error) {
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	target, err := s.loadResumeTarget(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	defer target.release()
	newVM, err := s.allocateReplacementVM(ctx, replacementVMParams{
		row:      target.row,
		snap:     target.snap,
		manifest: target.manifest,
		guard:    guard,
	})
	if err != nil {
		return types.Sandbox{}, err
	}

	cleanupCandidate := func(cause error) (types.Sandbox, error) {
		bg := context.Background()
		if revErr := s.revokeEgress(sandboxID); revErr != nil {
			slog.Warn("silo failed to revoke egress during resume cleanup", "sandbox", sandboxID, errs.LogAttr(revErr))
		}
		if cleanErr := s.markVMDeletingAndCleanup(bg, newVM); cleanErr != nil {
			slog.Warn("silo deferred failed resume candidate VM cleanup", "sandbox", sandboxID, "vm", newVM.ID, errs.LogAttr(cleanErr))
		}
		return types.Sandbox{}, cause
	}

	if err := s.startClonedVM(ctx, newVM, target.snap, target.manifest); err != nil {
		return cleanupCandidate(err)
	}

	nextSettings := target.settings
	nextSettings.Deadline = time.Now().UTC().Add(time.Duration(target.settings.TTLSeconds) * time.Second)
	nextSettings.PausedUntil = time.Time{}
	nextSettings.PauseOpID = ""
	nextSettings.ActiveEpoch = s.epoch
	nextSettings.ActiveRevision = target.settings.ActiveRevision + 1

	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             newVM,
		SandboxID:      sandboxID,
		TenantID:       target.row.TenantID,
		Settings:       nextSettings,
		ActiveRevision: nextSettings.ActiveRevision,
		ResetIdentity:  false,
		ExpectFrozen:   true,
	})
	if err != nil {
		return cleanupCandidate(err)
	}
	// Drop our pin so the resume transaction can reclaim snapshot quota
	// immediately when the suspension is the last reference.
	target.release()
	if err := s.commitResumedSandbox(ctx, resumeCommitParams{
		sandboxID: sandboxID,
		vm:        newVM,
		policy:    directPolicy,
		settings:  nextSettings,
		snap:      target.snap,
	}); err != nil {
		return cleanupCandidate(err)
	}

	return s.catalog.Get(ctx, principal, sandboxID)
}

func (s *Service) loadResumeTarget(ctx context.Context, principal auth.Principal, sandboxID string) (resumeTarget, error) {
	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return resumeTarget{}, err
	}
	if row.State != types.StatePaused || !row.SuspendedSnapshotID.Valid {
		return resumeTarget{}, errs.Fail(ErrConflict, "sandbox.resume.not_paused",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	if row.Fenced != 0 {
		return resumeTarget{}, errs.Fail(ErrConflict, "sandbox.resume.fenced", slog.String("sandbox", sandboxID))
	}
	if !time.Now().UTC().Before(settings.PausedUntil) {
		return resumeTarget{}, errs.Fail(ErrConflict, "sandbox.resume.paused_expired", slog.String("sandbox", sandboxID))
	}
	snap, manifest, release, err := s.pinSource(ctx, func(tx *sql.Tx) (dbgen.Snapshot, error) {
		return suspendedSnapshot(ctx, tx, row)
	})
	if err != nil {
		return resumeTarget{}, err
	}
	return resumeTarget{
		release:  release,
		row:      row,
		settings: settings,
		snap:     snap,
		manifest: manifest,
	}, nil
}

func (s *Service) allocateReplacementVM(ctx context.Context, params replacementVMParams) (VMRecord, error) {
	var newVM VMRecord
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		current, err := suspendedSnapshot(ctx, tx, params.row)
		if err != nil {
			return err
		}
		if current.ManifestSha256 != params.snap.ManifestSha256 {
			return ErrConflict
		}
		var allocErr error
		newVM, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:          params.row.TenantID,
			SandboxID:         params.row.ID,
			Purpose:           "sandbox",
			ImageDigest:       params.manifest.Image,
			Shape:             params.manifest.Shape,
			BackingSnapshotID: params.snap.ID,
			HostBytes:         runtimeHostBytes(params.manifest.Shape),
		})
		if allocErr != nil {
			return allocErr
		}
		params.guard.MarkMutated()
		return nil
	})
	return newVM, err
}

func (s *Service) commitResumedSandbox(ctx context.Context, params resumeCommitParams) error {
	var retired bool
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		row, err := q.GetSandbox(ctx, params.sandboxID)
		if err != nil {
			return err
		}
		if row.State != types.StatePaused || row.SuspendedSnapshotID.String != params.snap.ID || row.TenantID != params.snap.TenantID {
			return ErrConflict
		}
		if err := updateVMRunningInTx(ctx, q, params.vm, params.settings.Policy.Mode, params.policy); err != nil {
			return err
		}
		if err := store.RequireOne(q.UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
			VmID:     params.vm.ID,
			Settings: store.MarshalDoc(params.settings),
			ID:       params.sandboxID,
		})); err != nil {
			return err
		}
		retired, err = s.retireSnapshotIfUnusedInTx(ctx, tx, params.snap.ID, true)
		return err
	})
	if err == nil && retired {
		s.cleanupRetired(ctx, params.snap.ID)
	}
	return err
}
