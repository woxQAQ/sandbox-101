package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// ActiveReferences summarizes images and credential versions currently referenced
// by non-deleted sandboxes, VMs, or snapshots.
type ActiveReferences struct {
	ImageDigests       map[string]bool
	CredentialVersions map[string]bool
}

// CollectResult summarizes candidates, collected, and deferred sandbox/VM/snapshot GC items.
type CollectResult struct {
	Candidates []types.GCItem
	Collected  []types.GCItem
	Deferred   []types.GCItem
}

// ReconcileStartup performs fast single-pass startup convergence:
//   - Marks crash-interrupted in_flight idempotency keys as outcome_unknown so retries never bypass deduplication.
//   - Marks interrupted provisioning sandboxes, creating VMs, and capturing snapshots as deleting/terminated.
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
		allSnaps, err := q.ListAllSnapshots(ctx)
		if err != nil {
			return err
		}
		for _, snap := range allSnaps {
			if snap.State == "capturing" {
				if _, err := q.MarkSnapshotDeleting(ctx, snap.ID); err != nil {
					return err
				}
			}
		}
		return nil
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
			case state == types.StatePaused && sb.SnapshotID == "":
				reason = "paused sandbox has no sleep snapshot"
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
		obs, err := s.backend.Inspect(ctx, vm.Resource(s.stateDir))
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
			// Live VMM survives daemon restart; dataplane ReconcileBindings will rebind egress.
			continue
		}
		// Dead VMM: if it was a warm/build VM mark deleting; if bound to a sandbox mark failed + stopped.
		s.markExitedVMAtStartup(ctx, vm)
	}
	return nil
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

// Collect cleans up deleting VMs, deleting/unreferenced unpublished snapshots,
// and expired idempotency keys. When dryRun is true it only reports candidates.
func (s *Service) Collect(ctx context.Context, dryRun bool, batch int) (CollectResult, error) {
	var out CollectResult
	if batch <= 0 {
		batch = 64
	}

	processed, err := s.collectDeletingVMs(ctx, dryRun, batch, &out)
	if err != nil {
		return out, err
	}
	if err := s.collectSnapshots(ctx, dryRun, batch-processed, &out); err != nil {
		return out, err
	}

	if !dryRun {
		retentionCutoff := time.Now().UTC().Add(-idempotencyRetention).Format(time.RFC3339Nano)
		_ = store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).PurgeOldIdempotencyKeys(ctx, retentionCutoff)
			return err
		})
	}

	return out, nil
}

func (s *Service) collectDeletingVMs(ctx context.Context, dryRun bool, limit int, out *CollectResult) (int, error) {
	deletingVMs, err := dbgen.New(s.database).ListCollectibleDeletingVMs(ctx)
	if err != nil {
		return 0, err
	}
	processed := 0
	for _, row := range deletingVMs {
		if processed >= limit {
			break
		}
		item := types.GCItem{
			Kind:     "vm",
			ID:       row.ID,
			TenantID: row.TenantID,
		}
		out.Candidates = append(out.Candidates, item)
		processed++
		if dryRun {
			continue
		}
		vm, decErr := vmRecordFromRow(row)
		if decErr != nil {
			slog.Warn("silo gc cleaning deleting vm with corrupted metadata", "vm", row.ID, errs.LogAttr(decErr))
		}
		if cleanErr := s.cleanupVM(ctx, vm); cleanErr != nil {
			item.Reason = cleanErr.Error()
			out.Deferred = append(out.Deferred, item)
			continue
		}
		out.Collected = append(out.Collected, item)
	}
	return processed, nil
}

func (s *Service) collectSnapshots(ctx context.Context, dryRun bool, limit int, out *CollectResult) error {
	q := dbgen.New(s.database)
	now := time.Now().UTC()
	allSnaps, err := q.ListAllSnapshots(ctx)
	if err != nil {
		return err
	}
	processed := 0
	for _, snap := range allSnaps {
		if processed >= limit {
			break
		}
		isUnpublished := snap.State == "ready" && snap.Published == 0
		isExpiredCheckpoint := snap.State == "ready" && snap.Published == 1 && isSnapshotExpired(snap, now)
		canCollect := snap.State == "deleting" || isUnpublished || isExpiredCheckpoint
		if !canCollect {
			continue
		}
		item := types.GCItem{
			Kind:     "snapshot",
			ID:       snap.ID,
			TenantID: snap.TenantID,
		}
		if isExpiredCheckpoint && !dryRun {
			if s.retireAndCollectExpiredSnapshot(ctx, snap, now, out) {
				processed++
			}
			continue
		}
		if isUnpublished && !dryRun {
			if s.retireAndCollectUnpublishedSnapshot(ctx, snap, out) {
				processed++
			}
			continue
		}
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snap.ID)
		if err != nil {
			return err
		}
		if sbCount > 0 || s.pins.Pinned(snap.ID) {
			continue
		}
		out.Candidates = append(out.Candidates, item)
		processed++
		if dryRun {
			continue
		}
		s.collectSnapshotItem(ctx, out, snap, item)
	}
	return nil
}

func (s *Service) retireAndCollectExpiredSnapshot(ctx context.Context, snap dbgen.Snapshot, now time.Time, out *CollectResult) bool {
	item := types.GCItem{
		Kind:     "snapshot",
		ID:       snap.ID,
		TenantID: snap.TenantID,
	}
	outcome, retireErr := s.retireExpiredSnapshot(ctx, snap.ID, now)
	if retireErr != nil {
		slog.Warn("silo failed to retire expired snapshot", "snapshot", snap.ID, errs.LogAttr(retireErr))
		item.Reason = retireErr.Error()
		out.Deferred = append(out.Deferred, item)
		return true
	}
	switch outcome {
	case retireNoop:
		// Snapshot was concurrently renewed, unpublished, or deleted.
		return false
	case retireUnpublished:
		item.Reason = "unpublished expired snapshot; referenced by active sandbox or clone"
		out.Deferred = append(out.Deferred, item)
		return true
	case retireDeleting:
		out.Candidates = append(out.Candidates, item)
		s.collectSnapshotItem(ctx, out, snap, item)
		return true
	default:
		return false
	}
}

func (s *Service) retireAndCollectUnpublishedSnapshot(ctx context.Context, snap dbgen.Snapshot, out *CollectResult) bool {
	item := types.GCItem{
		Kind:     "snapshot",
		ID:       snap.ID,
		TenantID: snap.TenantID,
	}
	marked, retireErr := s.retireUnpublishedSnapshot(ctx, snap.ID)
	if retireErr != nil {
		slog.Warn("silo failed to retire unpublished snapshot", "snapshot", snap.ID, errs.LogAttr(retireErr))
		item.Reason = retireErr.Error()
		out.Deferred = append(out.Deferred, item)
		return true
	}
	if !marked {
		return false
	}
	out.Candidates = append(out.Candidates, item)
	s.collectSnapshotItem(ctx, out, snap, item)
	return true
}

// retireUnpublishedSnapshot atomically transitions an unreferenced unpublished
// ready snapshot to state='deleting' before any disk removal. It returns false
// if the snapshot was concurrently published, referenced, pinned, or removed.
func (s *Service) retireUnpublishedSnapshot(ctx context.Context, snapID string) (bool, error) {
	marked := false
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		current, err := q.GetSnapshot(ctx, snapID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if current.State != "ready" || current.Published != 0 {
			return nil
		}
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snapID)
		if err != nil {
			return err
		}
		if sbCount > 0 || s.pins.Pinned(snapID) {
			return nil
		}
		if _, err = q.MarkSnapshotDeleting(ctx, snapID); err != nil {
			return err
		}
		marked = true
		return nil
	})
	return marked, err
}

type retireOutcome int

const (
	retireNoop retireOutcome = iota
	retireUnpublished
	retireDeleting
)

func (s *Service) collectSnapshotItem(ctx context.Context, out *CollectResult, snap dbgen.Snapshot, item types.GCItem) {
	removed, cleanErr := s.cleanupSnapshot(ctx, snap)
	if cleanErr != nil {
		item.Reason = cleanErr.Error()
		out.Deferred = append(out.Deferred, item)
		return
	}
	if !removed {
		item.Reason = "referenced by active sandbox or clone"
		out.Deferred = append(out.Deferred, item)
		return
	}
	out.Collected = append(out.Collected, item)
}

// retireExpiredSnapshot atomically transitions an expired published snapshot to
// state='deleting' when unreferenced (returning retireDeleting), unpublishes it
// (published=0) while preserving its files when still referenced (returning
// retireUnpublished), or returns retireNoop if it is no longer an expired
// published snapshot.
func (s *Service) retireExpiredSnapshot(ctx context.Context, snapID string, now time.Time) (retireOutcome, error) {
	outcome := retireNoop
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		current, err := q.GetSnapshot(ctx, snapID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if current.State != "ready" || current.Published != 1 || !isSnapshotExpired(current, now) {
			return nil
		}
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snapID)
		if err != nil {
			return err
		}
		if sbCount > 0 || s.pins.Pinned(snapID) {
			if _, err = q.SetSnapshotPublished(ctx, dbgen.SetSnapshotPublishedParams{
				Published: 0,
				ExpiresAt: "",
				ID:        snapID,
			}); err != nil {
				return err
			}
			outcome = retireUnpublished
			return nil
		}
		if _, err = q.MarkSnapshotDeleting(ctx, snapID); err != nil {
			return err
		}
		outcome = retireDeleting
		return nil
	})
	return outcome, err
}

// ActiveReferences returns all image digests and credential version IDs
// currently referenced by live sandboxes, VMs, or snapshots.
func (s *Service) ActiveReferences(ctx context.Context) (ActiveReferences, error) {
	refs := ActiveReferences{
		ImageDigests:       map[string]bool{},
		CredentialVersions: map[string]bool{},
	}
	q := dbgen.New(s.database)

	vms, err := q.ListVMs(ctx)
	if err != nil {
		return refs, err
	}
	for _, vm := range vms {
		if vm.ImageDigest != "" {
			refs.ImageDigests[vm.ImageDigest] = true
		}
	}

	snaps, err := q.ListAllSnapshots(ctx)
	if err != nil {
		return refs, err
	}
	for _, snap := range snaps {
		if manifest, decErr := decodeSnapshotManifest(snap.Manifest); decErr == nil && manifest.Image != "" {
			refs.ImageDigests[manifest.Image] = true
		}
	}

	sbs, err := q.ListSandboxes(ctx)
	if err != nil {
		return refs, err
	}
	for _, sb := range sbs {
		if sb.State == types.StateTerminated {
			continue
		}
		if sb.ImageDigest != "" {
			refs.ImageDigests[sb.ImageDigest] = true
		}
		if settings, present, decErr := store.UnmarshalDoc[Settings](sb.Settings); decErr == nil && present && settings.CredentialsVersion != "" {
			refs.CredentialVersions[settings.CredentialsVersion] = true
		}
	}

	return refs, nil
}

// VerifyReadySnapshots performs full offline SHA-256, inode stat, and COW
// topology verification for every ready snapshot recorded in db.
func VerifyReadySnapshots(ctx context.Context, db store.DBTX) (int, error) {
	snaps, err := dbgen.New(db).ListAllSnapshots(ctx)
	if err != nil {
		return 0, err
	}
	verified := 0
	for _, snap := range snaps {
		if snap.State != "ready" {
			continue
		}
		if err := ctx.Err(); err != nil {
			return verified, err
		}
		manifest, err := decodeSnapshotManifest(snap.Manifest)
		if err != nil {
			return verified, fmt.Errorf("snapshot %s manifest invalid: %w", snap.ID, err)
		}
		memoryBytes := uint64(manifest.Shape.MemoryMiB) << 20
		if err := storage.VerifyRestoreSourceIdentity(storage.SnapshotSource{
			Path:        snap.Directory,
			Directory:   manifest.Directory,
			Files:       manifest.Files,
			FileStats:   manifest.FileStats,
			MemoryBytes: memoryBytes,
		}); err != nil {
			return verified, fmt.Errorf("snapshot %s identity verification failed: %w", snap.ID, err)
		}
		if snap.Published == 1 || len(manifest.Files) > 0 {
			if err := storage.VerifyRestoreSourceFiles(snap.Directory, manifest.Directory, manifest.Files, memoryBytes); err != nil {
				return verified, fmt.Errorf("snapshot %s checksum verification failed: %w", snap.ID, err)
			}
		} else {
			if err := storage.ValidateCOWTopology(filepath.Join(snap.Directory, "ch"), memoryBytes); err != nil {
				return verified, fmt.Errorf("snapshot %s topology verification failed: %w", snap.ID, err)
			}
		}
		verified++
	}
	return verified, nil
}
