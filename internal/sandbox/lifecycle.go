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
	end, err := s.beginMutation(false)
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
		return s.pauseLocked(ctx, principal, sandboxID, guard)
	})
}

func (s *Service) pauseLocked(ctx context.Context, principal auth.Principal, sandboxID string, guard *idemGuard) (types.Sandbox, error) {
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
	vm, err := s.loadVM(ctx, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if err := tenant.CheckBudget(ctx, s.database, row.TenantID, tenant.Usage{
		StorageMiB: snapshotStorageMiB(vm.Shape),
	}); err != nil {
		return types.Sandbox{}, err
	}

	guard.MarkMutated()
	if s.connections != nil {
		s.connections.CloseSandboxConnections(sandboxID)
	}
	if err := s.activations.RevokeEgressBinding(sandboxID); err != nil {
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
	snap := captured.Snapshot

	settings.PausedUntil = time.Now().UTC().Add(s.pausedTTL)
	settings.ActiveEpoch = ""
	settings.ActiveRevision++

	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if err := store.RequireOne(q.UpdateSandboxPaused(ctx, dbgen.UpdateSandboxPausedParams{
			SnapshotID: snap.ID,
			Settings:   store.MarshalDoc(settings),
			ID:         sandboxID,
		})); err != nil {
			return err
		}
		_, err := q.MarkVMDeleting(ctx, vm.ID)
		return err
	}); err != nil {
		return types.Sandbox{}, err
	}

	// Best-effort immediate teardown; any failure leaves the VM deleting for GC.
	if err := s.cleanupVM(context.WithoutCancel(ctx), vm); err != nil {
		slog.Warn("silo deferred paused VM cleanup", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(err))
	}

	return s.catalog.Get(ctx, principal, sandboxID)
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
	end, err := s.beginMutation(false)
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

func (s *Service) resumeLocked(ctx context.Context, principal auth.Principal, sandboxID string, guard *idemGuard) (types.Sandbox, error) {
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State != types.StatePaused || row.SnapshotID == "" {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.resume.not_paused",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	if row.Fenced != 0 {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.resume.fenced", slog.String("sandbox", sandboxID))
	}
	if !time.Now().UTC().Before(settings.PausedUntil) {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.resume.paused_expired", slog.String("sandbox", sandboxID))
	}

	snap, err := dbgen.New(s.database).GetSnapshot(ctx, row.SnapshotID)
	if err != nil {
		return types.Sandbox{}, err
	}
	manifest, err := decodeSnapshotManifest(snap.Manifest)
	if err != nil {
		return types.Sandbox{}, err
	}

	var newVM VMRecord
	if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		var allocErr error
		newVM, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:          row.TenantID,
			SandboxID:         sandboxID,
			Purpose:           "sandbox",
			Generation:        row.ConfigRevision + 1,
			ImageDigest:       manifest.Image,
			Shape:             manifest.Shape,
			BackingSnapshotID: snap.ID,
			MemoryDigest:      manifest.Files["ch/memory-ranges"],
			HostBytes:         runtimeHostBytes(manifest.Shape),
		})
		if allocErr != nil {
			return allocErr
		}
		guard.MarkMutated()
		return nil
	}); err != nil {
		return types.Sandbox{}, err
	}

	cleanupCandidate := func(cause error) (types.Sandbox, error) {
		bg := context.Background()
		if revErr := s.activations.RevokeEgressBinding(sandboxID); revErr != nil {
			slog.Warn("silo failed to revoke egress during resume cleanup", "sandbox", sandboxID, errs.LogAttr(revErr))
		}
		if cleanErr := s.markVMDeletingAndCleanup(bg, newVM); cleanErr != nil {
			slog.Warn("silo deferred failed resume candidate VM cleanup", "sandbox", sandboxID, "vm", newVM.ID, errs.LogAttr(cleanErr))
		}
		return types.Sandbox{}, cause
	}

	if err := s.startClonedVM(ctx, newVM, snap, manifest); err != nil {
		return cleanupCandidate(err)
	}

	nextSettings := settings
	nextSettings.Deadline = time.Now().UTC().Add(time.Duration(settings.TTLSeconds) * time.Second)
	nextSettings.PausedUntil = time.Time{}
	nextSettings.ActiveEpoch = s.epoch
	nextSettings.ActiveRevision = settings.ActiveRevision + 1

	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             newVM,
		SandboxID:      sandboxID,
		TenantID:       row.TenantID,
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
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if err := store.RequireOne(q.UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
			VmID:     newVM.ID,
			Settings: store.MarshalDoc(nextSettings),
			ID:       sandboxID,
		})); err != nil {
			return err
		}
		if snap.Published == 0 {
			if _, err := q.MarkSnapshotDeleting(ctx, snap.ID); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return cleanupCandidate(err)
	}

	if snap.Published == 0 {
		if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), snap); err != nil {
			slog.Warn("silo deferred sleep snapshot cleanup", "sandbox", sandboxID, "snapshot", snap.ID, errs.LogAttr(err))
		}
	}

	return s.catalog.Get(ctx, principal, sandboxID)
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
	end, err := s.beginMutation(false)
	if err != nil {
		return types.Checkpoint{}, err
	}
	defer end()

	sandboxID := cmd.SandboxID
	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  types.ActionCheckpoint,
		Request: cmd,
	}, func(guard *idemGuard) (types.Checkpoint, error) {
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
			if row.SnapshotID == "" {
				return types.Checkpoint{}, errs.Fail(ErrConflict, "sandbox.checkpoint.missing_sleep_snapshot", slog.String("sandbox", sandboxID))
			}
			// Read and update the sleep snapshot atomically so repeated checkpoints
			// on the same paused sandbox never shorten an active TTL or race GC expiry.
			var publishedSnap dbgen.Snapshot
			if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
				q := dbgen.New(tx)
				existing, err := q.GetSnapshot(ctx, row.SnapshotID)
				if errors.Is(err, sql.ErrNoRows) {
					return errs.Fail(ErrConflict, "sandbox.checkpoint.missing_sleep_snapshot", slog.String("sandbox", sandboxID))
				}
				if err != nil {
					return err
				}
				expiresAt := mergedPublishedExpiresAt(existing, time.Now().UTC(), cmd.TTLSeconds)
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

		default:
			return types.Checkpoint{}, errs.Fail(ErrConflict, "sandbox.checkpoint.invalid_state",
				slog.String("sandbox", sandboxID),
				slog.String("state", row.State),
			)
		}
	})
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
	end, err := s.beginMutation(false)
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
	end, err := s.beginMutation(false)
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
		unlockLife := s.lifecycleLocks.Lock(cmd.SandboxID)
		defer unlockLife()
		unlockCfg := s.configLocks.Lock(cmd.SandboxID)
		defer unlockCfg()

		row, settings, err := s.loadAuthorizedSandbox(ctx, principal, cmd.SandboxID)
		if err != nil {
			return types.Sandbox{}, err
		}
		if row.State != types.StateRunning && row.State != types.StatePaused {
			return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rollback.invalid_state",
				slog.String("sandbox", row.ID),
				slog.String("state", row.State),
			)
		}
		if row.Fenced != 0 {
			return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rollback.fenced", slog.String("sandbox", row.ID))
		}
		snap, manifest, releasePin, err := s.loadAndPinPublishedSnapshot(ctx, principal, cmd.CheckpointID)
		if err != nil {
			return types.Sandbox{}, err
		}
		defer releasePin()
		if snap.TenantID != row.TenantID {
			return types.Sandbox{}, errs.Fail(auth.ErrNotVisible, "sandbox.rollback.foreign_checkpoint", slog.String("checkpoint", cmd.CheckpointID))
		}
		if snap.SourceSandboxID != "" && snap.SourceSandboxID != row.ID {
			return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rollback.other_sandbox_checkpoint",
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
			return types.Sandbox{}, errs.Fail(ErrIncompatible, "sandbox.rollback.shape_or_image_mismatch",
				slog.String("sandbox", row.ID),
				slog.String("checkpoint", cmd.CheckpointID),
			)
		}

		var oldVM *VMRecord
		if row.VmID != "" {
			loaded, vmErr := s.loadVM(ctx, row.VmID)
			if vmErr != nil {
				return types.Sandbox{}, vmErr
			}
			oldVM = &loaded
		}
		var oldSleepSnap *dbgen.Snapshot
		if row.State == types.StatePaused && row.SnapshotID != "" && row.SnapshotID != snap.ID {
			if loaded, snapErr := dbgen.New(s.database).GetSnapshot(ctx, row.SnapshotID); snapErr == nil && loaded.Published == 0 {
				oldSleepSnap = &loaded
			}
		}

		var newVM VMRecord
		if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
			var allocErr error
			newVM, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:          row.TenantID,
				SandboxID:         row.ID,
				Purpose:           "sandbox",
				Generation:        row.ConfigRevision + 1,
				ImageDigest:       manifest.Image,
				Shape:             manifest.Shape,
				BackingSnapshotID: snap.ID,
				MemoryDigest:      manifest.Files["ch/memory-ranges"],
				HostBytes:         runtimeHostBytes(manifest.Shape),
			})
			if allocErr != nil {
				return allocErr
			}
			guard.MarkMutated()
			return nil
		}); err != nil {
			return types.Sandbox{}, err
		}

		cleanupCandidate := func(cause error, revoked bool) (types.Sandbox, error) {
			bg := context.Background()
			if revoked {
				if revErr := s.activations.RevokeEgressBinding(row.ID); revErr != nil {
					slog.Warn("silo failed to revoke egress during rollback cleanup", "sandbox", row.ID, errs.LogAttr(revErr))
				}
			}
			if cleanErr := s.markVMDeletingAndCleanup(bg, newVM); cleanErr != nil {
				slog.Warn("silo deferred failed rollback candidate VM cleanup", "sandbox", row.ID, "vm", newVM.ID, errs.LogAttr(cleanErr))
			}
			return types.Sandbox{}, cause
		}

		if err := s.startClonedVM(ctx, newVM, snap, manifest); err != nil {
			return cleanupCandidate(err, false)
		}

		// Close active data connections and revoke egress only after the candidate
		// VM is cloned and ready to take over, so allocation or clone failures
		// leave the running sandbox intact.
		if s.connections != nil {
			s.connections.CloseSandboxConnections(row.ID)
		}
		if err := s.activations.RevokeEgressBinding(row.ID); err != nil {
			return cleanupCandidate(err, false)
		}

		nextSettings := settings
		nextSettings.Deadline = time.Now().UTC().Add(time.Duration(settings.TTLSeconds) * time.Second)
		nextSettings.PausedUntil = time.Time{}
		nextSettings.ActiveEpoch = s.epoch
		nextSettings.ActiveRevision = settings.ActiveRevision + 1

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
		if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			q := dbgen.New(tx)
			if err := store.RequireOne(q.UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
				VmID:     newVM.ID,
				Settings: store.MarshalDoc(nextSettings),
				ID:       row.ID,
			})); err != nil {
				return err
			}
			if oldVM != nil {
				if _, err := q.MarkVMDeleting(ctx, oldVM.ID); err != nil {
					return err
				}
			}
			if oldSleepSnap != nil {
				if _, err := q.MarkSnapshotDeleting(ctx, oldSleepSnap.ID); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return cleanupCandidate(err, true)
		}

		if oldVM != nil {
			if err := s.cleanupVM(context.WithoutCancel(ctx), *oldVM); err != nil {
				slog.Warn("silo deferred rollback old VM cleanup", "sandbox", row.ID, "vm", oldVM.ID, errs.LogAttr(err))
			}
		}
		if oldSleepSnap != nil {
			if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), *oldSleepSnap); err != nil {
				slog.Warn("silo deferred rollback sleep snapshot cleanup", "sandbox", row.ID, "snapshot", oldSleepSnap.ID, errs.LogAttr(err))
			}
		}

		return s.catalog.Get(ctx, principal, row.ID)
	})
}

// Release terminates a sandbox, revokes its connections and egress binding,
// and cleans up its VM and unpublished sleep snapshot. If cmd.LeaseDeadline is
// non-zero, release succeeds only if the current deadline still matches.
func (s *Service) Release(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.Sandbox, error) {
	if cmd.SandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.release", "release requires sandbox_id")
	}
	end, err := s.beginMutation(false)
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

	var vm *VMRecord
	if row.VmID != "" {
		vmRow, vmErr := dbgen.New(s.database).GetVM(ctx, row.VmID)
		if vmErr != nil && !errors.Is(vmErr, sql.ErrNoRows) {
			return types.Sandbox{}, vmErr
		}
		if vmErr == nil {
			loaded, decErr := vmRecordFromRow(vmRow)
			if decErr != nil {
				slog.Warn("silo releasing sandbox with corrupted vm metadata", "sandbox", sandboxID, "vm", vmRow.ID, errs.LogAttr(decErr))
			}
			vm = &loaded
		}
	}
	sleepSnap := s.loadUnpublishedSleepSnapshot(ctx, dbgen.New(s.database), row.SnapshotID)

	guard.MarkMutated()
	if s.connections != nil {
		s.connections.CloseSandboxConnections(sandboxID)
	}
	if err := s.activations.RevokeEgressBinding(sandboxID); err != nil {
		return types.Sandbox{}, err
	}

	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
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
	}); err != nil {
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

// ReapExpired pauses or releases running sandboxes whose lease deadline has
// elapsed and releases paused sandboxes whose paused_until has elapsed.
func (s *Service) ReapExpired(ctx context.Context) error {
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
			if _, err := s.pauseLocked(ctx, principal, row.ID, nil); err != nil && !errors.Is(err, ErrConflict) {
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
