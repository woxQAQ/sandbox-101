package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// Pause captures a sleep snapshot of a running sandbox, transitions it to paused,
// and tears down the previous VM.
func (s *Service) Pause(ctx context.Context, principal auth.Principal, key, sandboxID string) (types.Sandbox, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Sandbox{}, errs.Fail(auth.ErrForbidden, "sandbox.pause")
	}
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.pause", "pause requires sandbox_id")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  types.ActionPause,
		Request: struct {
			SandboxID string `json:"sandbox_id"`
		}{sandboxID},
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.pauseLocked(ctx, pauseParams{
			Principal: principal,
			SandboxID: sandboxID,
			Guard:     guard,
		})
	})
}

type pauseParams struct {
	Principal        auth.Principal
	SandboxID        string
	ExpectedDeadline time.Time
	Guard            *idemGuard
}

func (s *Service) pauseLocked(ctx context.Context, params pauseParams) (types.Sandbox, error) {
	principal, sandboxID, expectedDeadline, guard := params.Principal, params.SandboxID, params.ExpectedDeadline, params.Guard
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State != types.StateRunning || row.VmID == "" {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.pause.not_running",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	if row.Fenced != 0 {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.pause.fenced", slog.String("sandbox", sandboxID))
	}
	if !expectedDeadline.IsZero() && !settings.Deadline.Equal(expectedDeadline) {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.pause.deadline_changed", slog.String("sandbox", sandboxID))
	}
	vm, err := s.loadVM(ctx, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if err := tenant.CheckBudget(ctx, s.database, row.TenantID, tenant.Usage{
		StorageMiB: snapshotStorageMiB(vm.Shape),
	}); err != nil {
		return types.Sandbox{}, err
	}

	captured, err := s.captureVM(ctx, captureParams{
		VM:              vm,
		TenantID:        row.TenantID,
		SourceSandboxID: sandboxID,
		Published:       false,
		CheckQuota:      true,
		ResumeAfter:     false,
		Guard:           guard,
	})
	if err != nil {
		return types.Sandbox{}, err
	}
	defer captured.ReleasePin()

	nextSettings := settings
	nextSettings.PausedUntil = time.Now().UTC().Add(s.pausedTTL)
	nextSettings.ActiveEpoch = ""
	nextSettings.ActiveRevision++

	if err := s.commitPausedSandbox(ctx, pauseCommitParams{
		sandboxID:  sandboxID,
		snapshotID: captured.Snapshot.ID,
		vmID:       vm.ID,
		settings:   nextSettings,
	}); err != nil {
		s.recoverFailedPauseCommit(sandboxID, vm, settings, captured)
		return types.Sandbox{}, err
	}

	if s.connections != nil {
		s.connections.CloseSandboxConnections(sandboxID)
	}
	revErr := s.revokeEgress(sandboxID)
	if revErr != nil {
		slog.Warn("silo failed to revoke egress after pause commit", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(revErr))
	}

	// Best-effort immediate teardown; any failure leaves the VM deleting for GC.
	if err := s.cleanupVM(context.WithoutCancel(ctx), vm); err != nil {
		slog.Warn("silo deferred paused VM cleanup", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(err))
	} else if revErr != nil {
		_ = s.revokeEgress(sandboxID)
	}

	return s.catalog.Get(ctx, principal, sandboxID)
}

type pauseCommitParams struct {
	sandboxID  string
	snapshotID string
	vmID       string
	settings   Settings
}

func (s *Service) commitPausedSandbox(ctx context.Context, params pauseCommitParams) error {
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if err := store.RequireOne(q.UpdateSandboxPaused(ctx, dbgen.UpdateSandboxPausedParams{
			SnapshotID: params.snapshotID,
			Settings:   store.MarshalDoc(params.settings),
			ID:         params.sandboxID,
		})); err != nil {
			return err
		}
		_, err := q.MarkVMDeleting(ctx, params.vmID)
		return err
	})
}

func (s *Service) recoverFailedPauseCommit(sandboxID string, vm VMRecord, origSettings Settings, captured captureResult) {
	bg := context.Background()
	snap := captured.Snapshot
	markedDeleting := true
	if err := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).MarkSnapshotDeleting(bg, snap.ID)
		return err
	}); err != nil {
		markedDeleting = false
		slog.Warn("silo failed to mark unadopted sleep snapshot deleting", "sandbox", sandboxID, "snapshot", snap.ID, errs.LogAttr(err))
	}
	captured.ReleasePin()
	if markedDeleting {
		if _, err := s.cleanupSnapshot(bg, snap); err != nil {
			slog.Warn("silo deferred unadopted sleep snapshot cleanup", "sandbox", sandboxID, "snapshot", snap.ID, errs.LogAttr(err))
		}
	}
	if err := s.backend.Unpause(bg, vm.Resource(s.stateDir)); err != nil {
		slog.Warn("silo failed to unpause VM after pause commit failure", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(err))
		if time.Now().UTC().Before(origSettings.Deadline) {
			s.fenceSandbox(bg, sandboxID)
		}
	}
}

func (s *Service) fenceSandbox(ctx context.Context, sandboxID string) {
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).SetSandboxFence(ctx, dbgen.SetSandboxFenceParams{
			Fenced: 1,
			ID:     sandboxID,
		}))
	}); err != nil {
		slog.Warn("silo failed to fence sandbox", "sandbox", sandboxID, errs.LogAttr(err))
	}
}

// Resume restores a paused sandbox from its sleep snapshot onto a fresh VM and
// cleans up an unpublished sleep snapshot once running.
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
		Action:  types.ActionResume,
		Request: struct {
			SandboxID string `json:"sandbox_id"`
		}{sandboxID},
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.resumeLocked(ctx, principal, sandboxID, guard)
	})
}

type resumeTarget struct {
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
	vmID      string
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
	nextSettings.ActiveEpoch = s.epoch
	nextSettings.ActiveRevision = target.settings.ActiveRevision + 1

	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             newVM,
		SandboxID:      sandboxID,
		TenantID:       target.row.TenantID,
		Settings:       nextSettings,
		ActiveRevision: nextSettings.ActiveRevision,
		ResetIdentity:  false,
	})
	if err != nil {
		return cleanupCandidate(err)
	}
	if err := s.persistVMRunning(ctx, newVM, nextSettings.Policy.Mode, directPolicy); err != nil {
		return cleanupCandidate(err)
	}
	if err := s.commitResumedSandbox(ctx, resumeCommitParams{
		sandboxID: sandboxID,
		vmID:      newVM.ID,
		settings:  nextSettings,
		snap:      target.snap,
	}); err != nil {
		return cleanupCandidate(err)
	}

	if target.snap.Published == 0 {
		if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), target.snap); err != nil {
			slog.Warn("silo deferred sleep snapshot cleanup", "sandbox", sandboxID, "snapshot", target.snap.ID, errs.LogAttr(err))
		}
	}

	return s.catalog.Get(ctx, principal, sandboxID)
}

func (s *Service) loadResumeTarget(ctx context.Context, principal auth.Principal, sandboxID string) (resumeTarget, error) {
	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return resumeTarget{}, err
	}
	if row.State != types.StatePaused || row.SnapshotID == "" {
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
	snap, err := dbgen.New(s.database).GetSnapshot(ctx, row.SnapshotID)
	if err != nil {
		return resumeTarget{}, err
	}
	manifest, err := decodeSnapshotManifest(snap.Manifest)
	if err != nil {
		return resumeTarget{}, err
	}
	return resumeTarget{
		row:      row,
		settings: settings,
		snap:     snap,
		manifest: manifest,
	}, nil
}

func (s *Service) allocateReplacementVM(ctx context.Context, params replacementVMParams) (VMRecord, error) {
	var newVM VMRecord
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		var allocErr error
		newVM, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:          params.row.TenantID,
			SandboxID:         params.row.ID,
			Purpose:           "sandbox",
			Generation:        params.row.ConfigRevision + 1,
			ImageDigest:       params.manifest.Image,
			Shape:             params.manifest.Shape,
			BackingSnapshotID: params.snap.ID,
			MemoryDigest:      params.manifest.Files["ch/memory-ranges"],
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
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if err := store.RequireOne(q.UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
			VmID:     params.vmID,
			Settings: store.MarshalDoc(params.settings),
			ID:       params.sandboxID,
		})); err != nil {
			return err
		}
		if params.snap.Published == 0 {
			if _, err := q.MarkSnapshotDeleting(ctx, params.snap.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

// Checkpoint publishes a durable checkpoint from a running or paused sandbox.
// Paused sandboxes publish their existing sleep snapshot without waking up.
// Optional cmd.TTLSeconds sets an expiration deadline (0 never expires).
func (s *Service) Checkpoint(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.Checkpoint, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Checkpoint{}, errs.Fail(auth.ErrForbidden, "sandbox.checkpoint")
	}
	if cmd.SandboxID == "" {
		return types.Checkpoint{}, errs.InvalidInput("sandbox.checkpoint", "checkpoint requires sandbox_id")
	}
	if err := validateSnapshotTTL(cmd.TTLSeconds); err != nil {
		return types.Checkpoint{}, err
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Checkpoint{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  types.ActionCheckpoint,
		Request: cmd,
	}, func(guard *idemGuard) (types.Checkpoint, error) {
		return s.checkpointLocked(ctx, principal, cmd, guard)
	})
}

func (s *Service) checkpointLocked(ctx context.Context, principal auth.Principal, cmd types.Command, guard *idemGuard) (types.Checkpoint, error) {
	sandboxID := cmd.SandboxID
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()

	row, _, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Checkpoint{}, err
	}
	if row.Fenced != 0 {
		return types.Checkpoint{}, errs.Fail(ErrConflict, "sandbox.checkpoint.fenced", slog.String("sandbox", sandboxID))
	}

	switch row.State {
	case types.StateRunning:
		vm, err := s.loadVM(ctx, row.VmID)
		if err != nil {
			return types.Checkpoint{}, err
		}
		captured, err := s.captureVM(ctx, captureParams{
			VM:              vm,
			TenantID:        row.TenantID,
			SourceSandboxID: sandboxID,
			Published:       true,
			TTLSeconds:      cmd.TTLSeconds,
			CheckQuota:      true,
			ResumeAfter:     true,
			Guard:           guard,
		})
		if err != nil {
			return types.Checkpoint{}, err
		}
		defer captured.ReleasePin()
		return projectCheckpoint(captured.Snapshot)

	case types.StatePaused:
		return s.publishPausedSnapshot(ctx, row, cmd.TTLSeconds, guard)

	default:
		return types.Checkpoint{}, errs.Fail(ErrConflict, "sandbox.checkpoint.invalid_state",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
}

func (s *Service) publishPausedSnapshot(ctx context.Context, row dbgen.Sandbox, ttlSeconds int64, guard *idemGuard) (types.Checkpoint, error) {
	if row.SnapshotID == "" {
		return types.Checkpoint{}, errs.Fail(ErrConflict, "sandbox.checkpoint.missing_sleep_snapshot", slog.String("sandbox", row.ID))
	}
	// Read and update the sleep snapshot atomically so repeated checkpoints
	// on the same paused sandbox never shorten an active TTL or race GC expiry.
	var publishedSnap dbgen.Snapshot
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		existing, err := q.GetSnapshot(ctx, row.SnapshotID)
		if errors.Is(err, sql.ErrNoRows) {
			return errs.Fail(ErrConflict, "sandbox.checkpoint.missing_sleep_snapshot", slog.String("sandbox", row.ID))
		}
		if err != nil {
			return err
		}
		expiresAt := mergedPublishedExpiresAt(existing, time.Now().UTC(), ttlSeconds)
		if err := store.RequireOne(q.SetSnapshotPublished(ctx, dbgen.SetSnapshotPublishedParams{
			Published: 1,
			ExpiresAt: expiresAt,
			ID:        row.SnapshotID,
		})); err != nil {
			return err
		}
		existing.Published = 1
		existing.ExpiresAt = expiresAt
		publishedSnap = existing
		guard.MarkMutated()
		return nil
	}); err != nil {
		return types.Checkpoint{}, err
	}
	return projectCheckpoint(publishedSnap)
}

// DeleteCheckpoint unpublishes checkpointID and immediately removes its files
// if no paused sandbox or in-flight clone references it; otherwise GC collects
// it once references drop.
func (s *Service) DeleteCheckpoint(ctx context.Context, principal auth.Principal, key, checkpointID string) error {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return errs.Fail(auth.ErrForbidden, "sandbox.delete_checkpoint")
	}
	if checkpointID == "" {
		return errs.InvalidInput("sandbox.delete_checkpoint", "delete checkpoint requires checkpoint_id")
	}
	end, err := s.beginMutation()
	if err != nil {
		return err
	}
	defer end()

	_, err = runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  types.ActionCheckpointDelete,
		Request: struct {
			CheckpointID string `json:"checkpoint_id"`
		}{checkpointID},
	}, func(guard *idemGuard) (struct{}, error) {
		snap, _, err := s.loadPublishedSnapshot(ctx, principal, checkpointID)
		if err != nil {
			return struct{}{}, err
		}
		var canDeleteNow bool
		if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			q := dbgen.New(tx)
			sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snap.ID)
			if err != nil {
				return err
			}
			if sbCount > 0 || s.pins.Pinned(snap.ID) {
				if _, err := q.SetSnapshotPublished(ctx, dbgen.SetSnapshotPublishedParams{
					Published: 0,
					ExpiresAt: "",
					ID:        snap.ID,
				}); err != nil {
					return err
				}
				guard.MarkMutated()
				return nil
			}
			canDeleteNow = true
			if _, err := q.MarkSnapshotDeleting(ctx, snap.ID); err != nil {
				return err
			}
			guard.MarkMutated()
			return nil
		}); err != nil {
			return struct{}{}, err
		}
		if canDeleteNow {
			if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), snap); err != nil {
				slog.Warn("silo deferred checkpoint cleanup", "checkpoint", checkpointID, errs.LogAttr(err))
			}
		}
		return struct{}{}, nil
	})
	return err
}

type rollbackTarget struct {
	row          dbgen.Sandbox
	settings     Settings
	snap         dbgen.Snapshot
	manifest     SnapshotManifest
	oldVM        *VMRecord
	oldSleepSnap *dbgen.Snapshot
	releasePin   func()
}

type rollbackCommitParams struct {
	sandboxID    string
	newVMID      string
	settings     Settings
	oldVM        *VMRecord
	oldSleepSnap *dbgen.Snapshot
}

// Rollback replaces a running or paused sandbox's state with a fresh VM cloned
// from checkpointID (owned by the same tenant and compatible shape), then tears
// down the old VM or unpublished sleep snapshot.
func (s *Service) Rollback(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.Sandbox, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Sandbox{}, errs.Fail(auth.ErrForbidden, "sandbox.rollback")
	}
	if cmd.SandboxID == "" || cmd.CheckpointID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.rollback", "rollback requires sandbox_id and checkpoint_id")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  types.ActionRollback,
		Request: cmd,
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.rollbackLocked(ctx, principal, cmd, guard)
	})
}

func (s *Service) rollbackLocked(ctx context.Context, principal auth.Principal, cmd types.Command, guard *idemGuard) (types.Sandbox, error) {
	unlockLife := s.lifecycleLocks.Lock(cmd.SandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(cmd.SandboxID)
	defer unlockCfg()

	target, err := s.prepareRollbackTarget(ctx, principal, cmd)
	if err != nil {
		return types.Sandbox{}, err
	}
	defer target.releasePin()

	row := target.row
	newVM, err := s.allocateReplacementVM(ctx, replacementVMParams{
		row:      row,
		snap:     target.snap,
		manifest: target.manifest,
		guard:    guard,
	})
	if err != nil {
		return types.Sandbox{}, err
	}

	cleanupCandidate := func(cause error, revoked bool) (types.Sandbox, error) {
		s.cleanupRollbackCandidate(target, newVM, revoked)
		return types.Sandbox{}, cause
	}

	if err := s.startClonedVM(ctx, newVM, target.snap, target.manifest); err != nil {
		return cleanupCandidate(err, false)
	}

	// Close active data connections and revoke egress only after the candidate
	// VM is cloned and ready to take over, so allocation or clone failures
	// leave the running sandbox intact.
	if s.connections != nil {
		s.connections.CloseSandboxConnections(row.ID)
	}
	if err := s.revokeEgress(row.ID); err != nil {
		return cleanupCandidate(err, true)
	}

	nextSettings := target.settings
	nextSettings.Deadline = time.Now().UTC().Add(time.Duration(target.settings.TTLSeconds) * time.Second)
	nextSettings.PausedUntil = time.Time{}
	nextSettings.ActiveEpoch = s.epoch
	nextSettings.ActiveRevision = target.settings.ActiveRevision + 1

	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             newVM,
		SandboxID:      row.ID,
		TenantID:       row.TenantID,
		Settings:       nextSettings,
		ActiveRevision: nextSettings.ActiveRevision,
		ResetIdentity:  false,
	})
	if err != nil {
		return cleanupCandidate(err, true)
	}
	if err := s.persistVMRunning(ctx, newVM, nextSettings.Policy.Mode, directPolicy); err != nil {
		return cleanupCandidate(err, true)
	}
	if err := s.commitRollbackSandbox(ctx, rollbackCommitParams{
		sandboxID:    row.ID,
		newVMID:      newVM.ID,
		settings:     nextSettings,
		oldVM:        target.oldVM,
		oldSleepSnap: target.oldSleepSnap,
	}); err != nil {
		return cleanupCandidate(err, true)
	}

	s.cleanupRollbackArtifacts(ctx, row.ID, target.oldVM, target.oldSleepSnap)
	return s.catalog.Get(ctx, principal, row.ID)
}

func (s *Service) prepareRollbackTarget(ctx context.Context, principal auth.Principal, cmd types.Command) (rollbackTarget, error) {
	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, cmd.SandboxID)
	if err != nil {
		return rollbackTarget{}, err
	}
	if row.State != types.StateRunning && row.State != types.StatePaused {
		return rollbackTarget{}, errs.Fail(ErrConflict, "sandbox.rollback.invalid_state",
			slog.String("sandbox", row.ID),
			slog.String("state", row.State),
		)
	}
	if row.Fenced != 0 {
		return rollbackTarget{}, errs.Fail(ErrConflict, "sandbox.rollback.fenced", slog.String("sandbox", row.ID))
	}
	snap, manifest, releasePin, err := s.loadAndPinPublishedSnapshot(ctx, principal, cmd.CheckpointID)
	if err != nil {
		return rollbackTarget{}, err
	}
	transferPin := false
	defer func() {
		if !transferPin {
			releasePin()
		}
	}()

	if snap.TenantID != row.TenantID {
		return rollbackTarget{}, errs.Fail(auth.ErrNotVisible, "sandbox.rollback.foreign_checkpoint", slog.String("checkpoint", cmd.CheckpointID))
	}
	if snap.SourceSandboxID != "" && snap.SourceSandboxID != row.ID {
		return rollbackTarget{}, errs.Fail(ErrConflict, "sandbox.rollback.other_sandbox_checkpoint",
			slog.String("sandbox", row.ID),
			slog.String("checkpoint", cmd.CheckpointID),
		)
	}
	currentShape := types.Shape{
		VCPUs:     int(row.Vcpus),
		MemoryMiB: row.MemoryMib,
		DiskMiB:   row.DiskMib,
	}
	if manifest.Shape != currentShape || manifest.Image != row.ImageDigest {
		return rollbackTarget{}, errs.Fail(ErrIncompatible, "sandbox.rollback.shape_or_image_mismatch",
			slog.String("sandbox", row.ID),
			slog.String("checkpoint", cmd.CheckpointID),
		)
	}

	var oldVM *VMRecord
	if row.VmID != "" {
		loaded, vmErr := s.loadVM(ctx, row.VmID)
		if vmErr != nil {
			return rollbackTarget{}, vmErr
		}
		oldVM = &loaded
	}
	var oldSleepSnap *dbgen.Snapshot
	if row.State == types.StatePaused && row.SnapshotID != "" && row.SnapshotID != snap.ID {
		if loaded, snapErr := dbgen.New(s.database).GetSnapshot(ctx, row.SnapshotID); snapErr == nil && loaded.Published == 0 {
			oldSleepSnap = &loaded
		}
	}

	transferPin = true
	return rollbackTarget{
		row:          row,
		settings:     settings,
		snap:         snap,
		manifest:     manifest,
		oldVM:        oldVM,
		oldSleepSnap: oldSleepSnap,
		releasePin:   releasePin,
	}, nil
}

func (s *Service) commitRollbackSandbox(ctx context.Context, params rollbackCommitParams) error {
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if err := store.RequireOne(q.UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
			VmID:     params.newVMID,
			Settings: store.MarshalDoc(params.settings),
			ID:       params.sandboxID,
		})); err != nil {
			return err
		}
		if params.oldVM != nil {
			if _, err := q.MarkVMDeleting(ctx, params.oldVM.ID); err != nil {
				return err
			}
		}
		if params.oldSleepSnap != nil {
			if _, err := q.MarkSnapshotDeleting(ctx, params.oldSleepSnap.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Service) cleanupRollbackCandidate(target rollbackTarget, newVM VMRecord, revoked bool) {
	bg := context.Background()
	sandboxID := target.row.ID
	if revoked {
		if revErr := s.revokeEgress(sandboxID); revErr != nil {
			slog.Warn("silo failed to revoke egress during rollback cleanup", "sandbox", sandboxID, errs.LogAttr(revErr))
		}
	}
	if cleanErr := s.markVMDeletingAndCleanup(bg, newVM); cleanErr != nil {
		slog.Warn("silo deferred failed rollback candidate VM cleanup", "sandbox", sandboxID, "vm", newVM.ID, errs.LogAttr(cleanErr))
	}
	if revoked && target.oldVM != nil {
		s.restoreRollbackSourceVM(bg, target)
	}
}

func (s *Service) restoreRollbackSourceVM(ctx context.Context, target rollbackTarget) {
	sandboxID := target.row.ID
	if !time.Now().UTC().Before(target.settings.Deadline) {
		return
	}
	_, err := s.activateVM(ctx, activationParams{
		VM:             *target.oldVM,
		SandboxID:      sandboxID,
		TenantID:       target.row.TenantID,
		Settings:       target.settings,
		ActiveRevision: target.settings.ActiveRevision,
		ResetIdentity:  false,
	})
	if err == nil {
		return
	}
	slog.Warn("silo failed to restore source VM after rollback failure; fencing sandbox",
		"sandbox", sandboxID,
		"vm", target.oldVM.ID,
		errs.LogAttr(err),
	)
	if revErr := s.revokeEgress(sandboxID); revErr != nil {
		slog.Warn("silo failed to revoke egress while fencing rollback source VM", "sandbox", sandboxID, errs.LogAttr(revErr))
	}
	s.fenceSandbox(ctx, sandboxID)
}

func (s *Service) cleanupRollbackArtifacts(ctx context.Context, sandboxID string, oldVM *VMRecord, oldSleepSnap *dbgen.Snapshot) {
	if oldVM != nil {
		if err := s.cleanupVM(context.WithoutCancel(ctx), *oldVM); err != nil {
			slog.Warn("silo deferred rollback old VM cleanup", "sandbox", sandboxID, "vm", oldVM.ID, errs.LogAttr(err))
		}
	}
	if oldSleepSnap != nil {
		if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), *oldSleepSnap); err != nil {
			slog.Warn("silo deferred rollback sleep snapshot cleanup", "sandbox", sandboxID, "snapshot", oldSleepSnap.ID, errs.LogAttr(err))
		}
	}
}

// Release terminates a sandbox, revokes its connections and egress binding,
// and cleans up its VM and unpublished sleep snapshot. If cmd.LeaseDeadline is
// non-zero, release succeeds only if the current deadline still matches.
func (s *Service) Release(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.Sandbox, error) {
	if cmd.SandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.release", "release requires sandbox_id")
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
		Action:  types.ActionRelease,
		Request: cmd,
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.releaseLocked(ctx, releaseParams{
			Principal:        principal,
			SandboxID:        cmd.SandboxID,
			ExpectedDeadline: cmd.LeaseDeadline,
			Guard:            guard,
		})
	})
}

type releaseParams struct {
	Principal        auth.Principal
	SandboxID        string
	ExpectedDeadline time.Time
	Guard            *idemGuard
}

func (s *Service) releaseLocked(ctx context.Context, params releaseParams) (types.Sandbox, error) {
	principal, sandboxID, expectedDeadline, guard := params.Principal, params.SandboxID, params.ExpectedDeadline, params.Guard
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State == types.StateTerminated {
		return s.catalog.Get(ctx, principal, sandboxID)
	}
	if !expectedDeadline.IsZero() {
		current := settings.Deadline
		if row.State == types.StatePaused {
			current = settings.PausedUntil
		}
		if !current.Equal(expectedDeadline) {
			return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.release.deadline_changed", slog.String("sandbox", sandboxID))
		}
	}

	vm, err := s.loadVMForRelease(ctx, sandboxID, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}
	sleepSnap := s.loadUnpublishedSleepSnapshot(ctx, dbgen.New(s.database), row.SnapshotID)

	guard.MarkMutated()
	if s.connections != nil {
		s.connections.CloseSandboxConnections(sandboxID)
	}
	if err := s.revokeEgress(sandboxID); err != nil {
		return types.Sandbox{}, err
	}

	if err := s.commitSandboxRelease(ctx, sandboxID, vm, sleepSnap); err != nil {
		return types.Sandbox{}, err
	}

	if vm != nil {
		if err := s.cleanupVM(context.WithoutCancel(ctx), *vm); err != nil {
			slog.Warn("silo deferred released VM cleanup", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(err))
		}
	}
	if sleepSnap != nil {
		if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), *sleepSnap); err != nil {
			slog.Warn("silo deferred released sleep snapshot cleanup", "sandbox", sandboxID, "snapshot", sleepSnap.ID, errs.LogAttr(err))
		}
	}

	return s.catalog.Get(ctx, principal, sandboxID)
}

func (s *Service) loadVMForRelease(ctx context.Context, sandboxID, vmID string) (*VMRecord, error) {
	if vmID == "" {
		return nil, nil
	}
	vmRow, err := dbgen.New(s.database).GetVM(ctx, vmID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	loaded, decErr := vmRecordFromRow(vmRow)
	if decErr != nil {
		slog.Warn("silo releasing sandbox with corrupted vm metadata", "sandbox", sandboxID, "vm", vmRow.ID, errs.LogAttr(decErr))
	}
	return &loaded, nil
}

func (s *Service) commitSandboxRelease(ctx context.Context, sandboxID string, vm *VMRecord, sleepSnap *dbgen.Snapshot) error {
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if err := store.RequireOne(q.MarkSandboxTerminated(ctx, dbgen.MarkSandboxTerminatedParams{
			LastError: "",
			ID:        sandboxID,
		})); err != nil {
			return err
		}
		if vm != nil {
			if _, err := q.MarkVMDeleting(ctx, vm.ID); err != nil {
				return err
			}
		}
		if sleepSnap != nil {
			if _, err := q.MarkSnapshotDeleting(ctx, sleepSnap.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

// ExpireLeases pauses or releases running sandboxes whose lease deadline has
// elapsed and releases paused sandboxes whose paused_until has elapsed.
func (s *Service) ExpireLeases(ctx context.Context) error {
	now := time.Now().UTC()
	var result error

	running, err := dbgen.New(s.database).ListSandboxesByState(ctx, types.StateRunning)
	if err != nil {
		return err
	}
	for _, row := range running {
		settings, present, err := store.UnmarshalDoc[Settings](row.Settings)
		if err != nil || !present || now.Before(settings.Deadline) {
			continue
		}
		principal := auth.Principal{
			Root:     true,
			TenantID: row.TenantID,
		}
		switch settings.OnExpire {
		case types.OnExpirePause:
			if _, err := s.pauseLocked(ctx, pauseParams{
				Principal:        principal,
				SandboxID:        row.ID,
				ExpectedDeadline: settings.Deadline,
			}); err != nil && !errors.Is(err, ErrConflict) {
				result = errors.Join(result, err)
			}
		default:
			if _, err := s.releaseLocked(ctx, releaseParams{
				Principal:        principal,
				SandboxID:        row.ID,
				ExpectedDeadline: settings.Deadline,
			}); err != nil && !errors.Is(err, ErrConflict) {
				result = errors.Join(result, err)
			}
		}
	}

	paused, err := dbgen.New(s.database).ListSandboxesByState(ctx, types.StatePaused)
	if err != nil {
		return errors.Join(result, err)
	}
	for _, row := range paused {
		settings, present, err := store.UnmarshalDoc[Settings](row.Settings)
		if err != nil || !present || now.Before(settings.PausedUntil) {
			continue
		}
		principal := auth.Principal{
			Root:     true,
			TenantID: row.TenantID,
		}
		if _, err := s.releaseLocked(ctx, releaseParams{
			Principal:        principal,
			SandboxID:        row.ID,
			ExpectedDeadline: settings.PausedUntil,
		}); err != nil && !errors.Is(err, ErrConflict) {
			result = errors.Join(result, err)
		}
	}
	return result
}
