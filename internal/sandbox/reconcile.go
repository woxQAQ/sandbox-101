package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/types"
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
//   - Purges crash-interrupted in_flight idempotency keys.
//   - Marks interrupted provisioning sandboxes, creating VMs, and capturing snapshots as deleting/terminated.
//   - Isolates single corrupted or unadoptable VM/sandbox objects as quarantined without blocking startup.
//   - Inspects running VMs: adopts live ones; marks dead ones stopped (and their sandboxes failed);
//     leaves uncertain (ErrUnknown) observations untouched with a warning.
func (s *Service) ReconcileStartup(ctx context.Context) error {
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if _, err := q.PurgeInFlightIdempotencyKeys(ctx); err != nil {
			return err
		}
		provSandboxes, err := q.ListSandboxesByState(ctx, types.StateProvisioning)
		if err != nil {
			return err
		}
		for _, sb := range provSandboxes {
			_, _ = q.MarkSandboxTerminated(ctx, dbgen.MarkSandboxTerminatedParams{
				LastError: "interrupted during provisioning",
				ID:        sb.ID,
			})
			if sb.VmID != "" {
				_, _ = q.MarkVMDeleting(ctx, sb.VmID)
			}
		}
		creatingVMs, err := q.ListVMsByState(ctx, "creating")
		if err != nil {
			return err
		}
		for _, vm := range creatingVMs {
			_, _ = q.MarkVMDeleting(ctx, vm.ID)
		}
		allSnaps, err := q.ListAllSnapshots(ctx)
		if err != nil {
			return err
		}
		for _, snap := range allSnaps {
			if snap.State == "capturing" {
				_, _ = q.MarkSnapshotDeleting(ctx, snap.ID)
			}
		}
		return nil
	}); err != nil {
		return err
	}

	quarantineObject := func(vmID, sandboxID, reason string) {
		_ = store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			q := dbgen.New(tx)
			if vmID != "" {
				_, _ = q.MarkVMState(ctx, dbgen.MarkVMStateParams{
					State:            "quarantined",
					QuarantineReason: reason,
					ID:               vmID,
				})
			}
			if sandboxID != "" {
				_, _ = q.MarkSandboxQuarantined(ctx, dbgen.MarkSandboxQuarantinedParams{
					QuarantineReason: reason,
					LastError:        reason,
					ID:               sandboxID,
				})
			}
			return nil
		})
	}

	// Isolate running/paused sandboxes whose persisted metadata is unreadable or
	// structurally broken before inspecting live VMs.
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
				reason = "corrupted sandbox settings: " + decErr.Error()
			case !present:
				reason = "empty sandbox settings"
			case state == types.StateRunning && sb.VmID == "":
				reason = "running sandbox has no bound vm"
			case state == types.StatePaused && sb.SnapshotID == "":
				reason = "paused sandbox has no sleep snapshot"
			}
			if reason != "" {
				slog.Warn("haven quarantined corrupted sandbox at startup", "sandbox", sb.ID, "vm", sb.VmID, "reason", reason)
				quarantineObject(sb.VmID, sb.ID, reason)
			}
		}
	}

	runningVMs, err := dbgen.New(s.database).ListVMsByState(ctx, "running")
	if err != nil {
		return err
	}
	for _, row := range runningVMs {
		vm, err := decodeVMRow(row)
		if err != nil {
			reason := "corrupted vm row: " + err.Error()
			slog.Warn("haven quarantined unreadable vm row during startup", "vm", row.ID, "sandbox", row.SandboxID, "error", err)
			quarantineObject(row.ID, row.SandboxID, reason)
			continue
		}
		obs, err := s.backend.Inspect(ctx, vm.Resource(s.stateDir))
		if err != nil {
			if errors.Is(err, errs.ErrUnknown) {
				slog.Warn("haven preserved VM with uncertain runtime state at startup", "vm", vm.ID, "error", err)
				continue
			}
			reason := "startup vm inspection failed: " + err.Error()
			slog.Warn("haven quarantined uninspectable vm at startup", "vm", vm.ID, "sandbox", vm.SandboxID, "error", err)
			quarantineObject(vm.ID, vm.SandboxID, reason)
			continue
		}
		if obs.Alive {
			// Live VMM survives daemon restart; dataplane ReconcileBindings will rebind egress.
			continue
		}
		// Dead VMM: if it was a warm/build VM mark deleting; if bound to a sandbox mark failed + stopped.
		_ = store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			q := dbgen.New(tx)
			if vm.Purpose == "warm" || vm.Purpose == "build" || vm.SandboxID == "" {
				_, _ = q.MarkVMDeleting(ctx, vm.ID)
				return nil
			}
			_, _ = q.MarkVMState(ctx, dbgen.MarkVMStateParams{
				State:            "stopped",
				QuarantineReason: "",
				ID:               vm.ID,
			})
			_, _ = q.MarkSandboxFailed(ctx, dbgen.MarkSandboxFailedParams{
				LastError: "vm exited while daemon was stopped",
				ID:        vm.SandboxID,
			})
			return nil
		})
	}
	return nil
}

// Collect cleans up deleting VMs, deleting/unreferenced unpublished snapshots,
// and expired idempotency keys. When dryRun is true it only reports candidates.
func (s *Service) Collect(ctx context.Context, dryRun bool, batch int) (CollectResult, error) {
	var out CollectResult
	if batch <= 0 {
		batch = 64
	}
	q := dbgen.New(s.database)
	processed := 0

	deletingVMs, err := q.ListVMsByState(ctx, "deleting")
	if err != nil {
		return out, err
	}
	for _, row := range deletingVMs {
		if processed >= batch {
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
		vm, decErr := decodeVMRow(row)
		if decErr != nil {
			item.Reason = decErr.Error()
			out.Deferred = append(out.Deferred, item)
			continue
		}
		if cleanErr := s.cleanupVM(ctx, vm); cleanErr != nil {
			item.Reason = cleanErr.Error()
			out.Deferred = append(out.Deferred, item)
			continue
		}
		out.Collected = append(out.Collected, item)
	}

	allSnaps, err := q.ListAllSnapshots(ctx)
	if err != nil {
		return out, err
	}
	for _, snap := range allSnaps {
		if processed >= batch {
			break
		}
		if snap.State != "deleting" && (snap.State != "ready" || snap.Published != 0) {
			continue
		}
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snap.ID)
		if err != nil {
			return out, err
		}
		if sbCount > 0 || s.pins.Pinned(snap.ID) {
			continue
		}
		item := types.GCItem{
			Kind:     "snapshot",
			ID:       snap.ID,
			TenantID: snap.TenantID,
		}
		out.Candidates = append(out.Candidates, item)
		processed++
		if dryRun {
			continue
		}
		removed, cleanErr := s.cleanupSnapshot(ctx, snap)
		if cleanErr != nil {
			item.Reason = cleanErr.Error()
			out.Deferred = append(out.Deferred, item)
			continue
		}
		if !removed {
			item.Reason = "referenced by active sandbox or clone"
			out.Deferred = append(out.Deferred, item)
			continue
		}
		out.Collected = append(out.Collected, item)
	}

	if !dryRun {
		cutoff := time.Now().UTC().Add(-idempotencyRetention).Format(time.RFC3339Nano)
		_ = store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).PurgeOldIdempotencyKeys(ctx, cutoff)
			return err
		})
	}

	return out, nil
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
