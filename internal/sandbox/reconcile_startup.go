package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/types"
)

// ReconcileStartup performs fast single-pass startup convergence:
//   - Marks crash-interrupted in_flight idempotency keys as outcome_unknown so retries never bypass deduplication.
//   - Marks interrupted provisioning sandboxes, creating VMs, and capturing snapshots as deleting/terminated.
//   - Marks ready snapshots without durable references as deleting.
//   - Isolates single corrupted or unadoptable VM/sandbox objects as quarantined without blocking startup.
//   - Inspects running VMs: adopts live ones; marks dead ones stopped (and their sandboxes failed);
//     leaves uncertain (ErrUnknown) observations untouched with a warning.
func (s *Service) ReconcileStartup(ctx context.Context) error {
	if err := s.reconcileInterruptedWrites(ctx); err != nil {
		return err
	}
	if err := s.quarantineBrokenSandboxes(ctx); err != nil {
		return err
	}
	return s.reconcileRunningVMs(ctx)
}

func (s *Service) reconcileInterruptedWrites(ctx context.Context) error {
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if _, err := q.MarkInFlightIdempotencyKeysOutcomeUnknown(ctx); err != nil {
			return err
		}
		provSandboxes, err := q.ListSandboxesByState(ctx, types.StateProvisioning)
		if err != nil {
			return err
		}
		for _, sb := range provSandboxes {
			if _, err := q.MarkSandboxTerminated(ctx, dbgen.MarkSandboxTerminatedParams{
				LastError: "interrupted during provisioning",
				ID:        sb.ID,
			}); err != nil {
				return err
			}
			if sb.VmID != "" {
				if _, err := q.MarkVMDeleting(ctx, sb.VmID); err != nil {
					return err
				}
			}
		}
		creatingVMs, err := q.ListVMsByState(ctx, "creating")
		if err != nil {
			return err
		}
		for _, vm := range creatingVMs {
			if _, err := q.MarkVMDeleting(ctx, vm.ID); err != nil {
				return err
			}
		}
		// No pre-crash pin survives startup. Leave physical removal to GC.
		return q.RetireInterruptedSnapshots(ctx)
	})
}

func (s *Service) quarantineStartupObject(ctx context.Context, vmID, sandboxID, reason string) {
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if vmID != "" {
			if _, err := q.MarkVMState(ctx, dbgen.MarkVMStateParams{
				State:            "quarantined",
				QuarantineReason: reason,
				ID:               vmID,
			}); err != nil {
				return err
			}
		}
		if sandboxID != "" {
			if _, err := q.MarkSandboxQuarantined(ctx, dbgen.MarkSandboxQuarantinedParams{
				QuarantineReason: reason,
				LastError:        reason,
				ID:               sandboxID,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		slog.Warn("silo failed to persist startup quarantine", "sandbox", sandboxID, "vm", vmID, "reason", reason, errs.LogAttr(err))
	}
}

// quarantineBrokenSandboxes isolates running/paused sandboxes whose persisted
// metadata is unreadable or structurally broken before inspecting live VMs.
func (s *Service) quarantineBrokenSandboxes(ctx context.Context) error {
	for _, state := range []string{types.StateRunning, types.StatePaused} {
		sbs, err := dbgen.New(s.database).ListSandboxesByState(ctx, state)
		if err != nil {
			return err
		}
		for _, sb := range sbs {
			_, present, decErr := store.UnmarshalDoc[Settings](sb.Settings)
			var reason string
			switch {
			case decErr != nil:
				reason = "corrupted sandbox settings"
			case !present:
				reason = "empty sandbox settings"
			case state == types.StateRunning && sb.VmID == "":
				reason = "running sandbox has no bound vm"
			case state == types.StatePaused && (!sb.SuspendedSnapshotID.Valid || sb.SuspendedSnapshotID.String == ""):
				reason = "paused sandbox has no sleep snapshot"
			case state == types.StatePaused:
				valid, err := dbgen.New(s.database).HasReadySnapshot(ctx, dbgen.HasReadySnapshotParams{
					ID:       sb.SuspendedSnapshotID.String,
					TenantID: sb.TenantID,
				})
				if err != nil {
					return err
				}
				if valid == 0 {
					reason = "paused sandbox has no ready sleep snapshot owned by its tenant"
				}
			}
			if reason != "" {
				slog.Warn("silo quarantined corrupted sandbox at startup", "sandbox", sb.ID, "vm", sb.VmID, "reason", reason, errs.LogAttr(decErr))
				s.quarantineStartupObject(ctx, sb.VmID, sb.ID, reason)
			}
		}
	}
	return nil
}

func (s *Service) reconcileRunningVMs(ctx context.Context) error {
	runningVMs, err := dbgen.New(s.database).ListVMsByState(ctx, "running")
	if err != nil {
		return err
	}
	for _, row := range runningVMs {
		vm, err := decodeVMRow(row)
		if err != nil {
			slog.Warn("silo quarantined unreadable vm row during startup", "vm", row.ID, "sandbox", row.SandboxID, errs.LogAttr(err))
			s.quarantineStartupObject(ctx, row.ID, row.SandboxID, "corrupted vm metadata")
			continue
		}
		obs, err := s.backend.Inspect(ctx, vm.Resource(s.dataDir))
		if err != nil {
			if errs.IsUncertain(err) || errs.IsTemporary(err) {
				slog.Warn("silo preserved VM with uncertain runtime state at startup", "vm", vm.ID, errs.LogAttr(err))
				continue
			}
			slog.Warn("silo quarantined uninspectable vm at startup", "vm", vm.ID, "sandbox", vm.SandboxID, errs.LogAttr(err))
			s.quarantineStartupObject(ctx, vm.ID, vm.SandboxID, "startup vm inspection failed")
			continue
		}
		if obs.Alive {
			if obs.Paused {
				s.reconcilePausedVMAtStartup(ctx, vm)
			}
			// Live VMM survives daemon restart; dataplane ReconcileBindings will rebind egress.
			continue
		}
		// Dead VMM: if it was a warm/build VM mark deleting; if bound to a sandbox mark failed + stopped.
		s.markExitedVMAtStartup(ctx, vm)
	}
	return nil
}

func (s *Service) reconcilePausedVMAtStartup(ctx context.Context, vm VMRecord) {
	if vm.Purpose != "sandbox" || vm.SandboxID == "" {
		if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).MarkVMDeleting(ctx, vm.ID)
			return err
		}); err != nil {
			slog.Warn("silo failed to mark paused non-sandbox vm deleting at startup", "vm", vm.ID, errs.LogAttr(err))
		}
		return
	}
	sb, err := dbgen.New(s.database).GetSandbox(ctx, vm.SandboxID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (sb.State != types.StateRunning || sb.VmID != vm.ID)) {
		if markErr := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).MarkVMDeleting(ctx, vm.ID)
			return err
		}); markErr != nil {
			slog.Warn("silo failed to mark detached paused vm deleting at startup", "vm", vm.ID, "sandbox", vm.SandboxID, errs.LogAttr(markErr))
		}
		return
	}
	if err != nil {
		slog.Warn("silo quarantined paused vm with unreadable sandbox at startup", "vm", vm.ID, "sandbox", vm.SandboxID, errs.LogAttr(err))
		s.quarantineStartupObject(ctx, vm.ID, vm.SandboxID, "startup paused vm sandbox lookup failed")
		return
	}
	settings, present, decErr := store.UnmarshalDoc[Settings](sb.Settings)
	if decErr != nil || !present {
		s.quarantineStartupObject(ctx, vm.ID, vm.SandboxID, "corrupted sandbox settings")
		return
	}
	// Preserve hard-fenced sandboxes untouched; only recover unfenced or rebind_in_progress sandboxes.
	if settings.HardFenced(sb.Fenced != 0) {
		return
	}
	expiredPauseInFlight := sb.Fenced == 0 && settings.PauseOpID != "" && !time.Now().UTC().Before(settings.Deadline)
	if !expiredPauseInFlight {
		if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			return setSandboxFenceInTx(ctx, tx, sb.ID, FenceReasonRebindInProgress)
		}); err != nil {
			slog.Warn("silo failed to mark paused sandbox rebind_in_progress at startup", "vm", vm.ID, "sandbox", sb.ID, errs.LogAttr(err))
			s.quarantineStartupObject(ctx, vm.ID, sb.ID, "startup paused vm fence update failed")
			return
		}
	}
	resource := vm.Resource(s.dataDir)
	unpauseCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.backend.SetNetworkEnabled(unpauseCtx, resource, false); err != nil {
		slog.Warn("silo failed to disable network on paused vm at startup", "vm", vm.ID, "sandbox", sb.ID, errs.LogAttr(err))
		s.quarantineStartupObject(ctx, vm.ID, sb.ID, "startup paused vm network isolation failed")
		return
	}
	if err := s.backend.Unpause(unpauseCtx, resource); err != nil {
		slog.Warn("silo failed to unpause crashed capture vm at startup", "vm", vm.ID, "sandbox", sb.ID, errs.LogAttr(err))
		s.quarantineStartupObject(ctx, vm.ID, sb.ID, "startup paused vm unpause failed")
	}
}

func (s *Service) markExitedVMAtStartup(ctx context.Context, vm VMRecord) {
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if vm.Purpose == "warm" || vm.Purpose == "build" || vm.SandboxID == "" {
			_, err := q.MarkVMDeleting(ctx, vm.ID)
			return err
		}
		if _, err := q.MarkVMState(ctx, dbgen.MarkVMStateParams{
			State:            "stopped",
			QuarantineReason: "",
			ID:               vm.ID,
		}); err != nil {
			return err
		}
		_, err := q.MarkSandboxFailed(ctx, dbgen.MarkSandboxFailedParams{
			LastError: "vm exited while daemon was stopped",
			ID:        vm.SandboxID,
		})
		return err
	}); err != nil {
		slog.Warn("silo failed to mark exited vm during startup reconciliation", "vm", vm.ID, "sandbox", vm.SandboxID, errs.LogAttr(err))
	}
}

// VerifyReadySnapshots returns verified durable snapshots and unreferenced
// ready remnants. A single query classifies each row in the same database view.
func VerifyReadySnapshots(ctx context.Context, db store.DBTX, snapshots *snapshot.Store) (int, int, error) {
	rows, err := dbgen.New(db).ListReadySnapshotsForVerification(ctx)
	if err != nil {
		return 0, 0, err
	}
	var verified, remnants int
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return verified, remnants, err
		}
		snap := row.Snapshot
		if row.Referenced == 0 {
			remnants++
			continue
		}
		manifest, err := snapshots.ReadManifestFromDisk(snap.ID, snap.ManifestSha256)
		if err == nil {
			err = validateSnapshotManifest(snap, manifest)
		}
		if err != nil {
			return verified, remnants, fmt.Errorf("snapshot %s manifest invalid: %w", snap.ID, err)
		}
		if !storage.CompleteCaptureFiles(manifest.Files) {
			return verified, remnants, fmt.Errorf("snapshot %s payload digest set incomplete", snap.ID)
		}
		source := storage.SnapshotSource{
			Path:        snapshots.Dir(snap.ID),
			Directory:   manifest.Directory,
			Files:       manifest.Files,
			FileStats:   manifest.FileStats,
			MemoryBytes: uint64(manifest.Shape.MemoryMiB) << 20,
		}
		if err := storage.VerifyRestoreSourceIdentity(source); err != nil {
			return verified, remnants, fmt.Errorf("snapshot %s identity verification failed: %w", snap.ID, err)
		}
		if err := storage.VerifyRestoreSourceFiles(source.Path, source.Directory, source.Files, source.MemoryBytes); err != nil {
			return verified, remnants, fmt.Errorf("snapshot %s checksum or topology verification failed: %w", snap.ID, err)
		}
		verified++
	}
	return verified, remnants, nil
}
