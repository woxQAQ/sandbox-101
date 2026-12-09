package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// ValidateWarmTargets validates configured warm-pool targets before startup.
func ValidateWarmTargets(targets []WarmTarget, maxWarm int) error {
	seen := map[string]bool{}
	for _, t := range targets {
		if t.TenantID == "" || t.SnapshotID == "" {
			return errors.New("warm target requires tenant and snapshot")
		}
		if t.Target < 0 || t.Target > maxWarm {
			return fmt.Errorf("warm target %d exceeds bound %d", t.Target, maxWarm)
		}
		key := t.TenantID + "\x00" + t.SnapshotID
		if seen[key] {
			return fmt.Errorf("duplicate warm target for tenant %s snapshot %s", t.TenantID, t.SnapshotID)
		}
		seen[key] = true
	}
	return nil
}

type warmClaimParams struct {
	TenantID   string
	SnapshotID string
	SandboxID  string
}

// tryClaimWarmVMInTx claims the oldest ready warm VM matching (TenantID, SnapshotID)
// inside the caller's write transaction.
func (s *Service) tryClaimWarmVMInTx(ctx context.Context, tx *sql.Tx, params warmClaimParams) (VMRecord, bool, error) {
	q := dbgen.New(tx)
	rows, err := q.ListWarmVMsForTarget(ctx, dbgen.ListWarmVMsForTargetParams{
		TenantID:       params.TenantID,
		PoolSnapshotID: params.SnapshotID,
	})
	if err != nil {
		return VMRecord{}, false, err
	}
	for _, row := range rows {
		if row.State != "running" || row.SandboxID != "" {
			continue
		}
		affected, err := q.ClaimWarmVM(ctx, dbgen.ClaimWarmVMParams{
			SandboxID: params.SandboxID,
			ID:        row.ID,
		})
		if err != nil {
			return VMRecord{}, false, err
		}
		if affected != 1 {
			continue
		}
		vm, err := decodeVMRow(row)
		if err != nil {
			return VMRecord{}, false, err
		}
		vm.Purpose = "sandbox"
		vm.SandboxID = params.SandboxID
		vm.PoolSnapshotID = ""
		return vm, true, nil
	}
	return VMRecord{}, false, nil
}

// MaintainWarmPool reconciles active warm VMs against configured WarmTargets:
// excess or obsolete warm VMs are retired, and missing warm VMs are cloned with
// network disabled and zero tenant credentials.
func (s *Service) MaintainWarmPool(ctx context.Context) error {
	if s.admissionGate.Draining() {
		return nil
	}
	if err := s.admissionGate.Check(); err != nil {
		return err
	}

	desired := make(map[string]WarmTarget, len(s.warmTargets))
	for _, t := range s.warmTargets {
		if t.Target > 0 {
			desired[t.TenantID+"\x00"+t.SnapshotID] = t
		}
	}

	existing, err := dbgen.New(s.database).ListAllWarmVMs(ctx)
	if err != nil {
		return err
	}

	now := time.Now().UTC()
	byTarget := map[string][]dbgen.Vm{}
	var retire []dbgen.Vm
	for _, row := range existing {
		key := row.TenantID + "\x00" + row.PoolSnapshotID
		target, configured := desired[key]
		if !configured {
			retire = append(retire, row)
			continue
		}
		// Retire if snapshot was unpublished, deleted, or expired.
		snap, snapErr := dbgen.New(s.database).GetSnapshot(ctx, row.PoolSnapshotID)
		if snapErr != nil || !isActivePublishedSnapshotForTenant(snap, row.TenantID, now) {
			retire = append(retire, row)
			continue
		}
		if len(byTarget[key]) >= target.Target {
			retire = append(retire, row)
			continue
		}
		byTarget[key] = append(byTarget[key], row)
	}

	var result error
	for _, row := range retire {
		vm, err := decodeVMRow(row)
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		if err := s.retireWarmVM(ctx, vm); err != nil {
			slog.Warn("silo deferred excess warm VM cleanup", "vm", vm.ID, errs.LogAttr(err))
		}
	}

	for _, target := range s.warmTargets {
		if target.Target <= 0 {
			continue
		}
		key := target.TenantID + "\x00" + target.SnapshotID
		have := len(byTarget[key])
		if have >= target.Target {
			continue
		}
		if err := s.refillWarmTarget(ctx, target, have, now); err != nil {
			result = errors.Join(result, err)
		}
		if ctx.Err() != nil || s.admissionGate.Draining() {
			return result
		}
	}
	return result
}

func (s *Service) refillWarmTarget(ctx context.Context, target WarmTarget, have int, now time.Time) error {
	// Pin before reading so concurrent expiry GC or checkpoint deletion cannot
	// remove the snapshot files while warm VMs are being cloned from it.
	releasePin := s.pins.Acquire(target.SnapshotID)
	defer releasePin()

	snap, err := dbgen.New(s.database).GetSnapshot(ctx, target.SnapshotID)
	if err != nil || !isActivePublishedSnapshotForTenant(snap, target.TenantID, now) {
		return nil
	}
	manifest, err := decodeSnapshotManifest(snap.Manifest)
	if err != nil {
		return nil
	}
	for i := have; i < target.Target; i++ {
		if ctx.Err() != nil || s.admissionGate.Draining() {
			return nil
		}
		if err := s.refillOneWarmVM(ctx, target, snap, manifest); err != nil {
			if errors.Is(err, ErrCapacityExhausted) {
				return nil
			}
			return err
		}
	}
	return nil
}

func isActivePublishedSnapshotForTenant(snap dbgen.Snapshot, tenantID string, now time.Time) bool {
	if snap.State != "ready" || snap.Published != 1 {
		return false
	}
	return snap.TenantID == tenantID && !isSnapshotExpired(snap, now)
}

func (s *Service) refillOneWarmVM(ctx context.Context, target WarmTarget, snap dbgen.Snapshot, manifest SnapshotManifest) error {
	var vm VMRecord
	if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		var allocErr error
		vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:          target.TenantID,
			PoolSnapshotID:    target.SnapshotID,
			Purpose:           "warm",
			Generation:        1,
			ImageDigest:       manifest.Image,
			Shape:             manifest.Shape,
			BackingSnapshotID: snap.ID,
			MemoryDigest:      manifest.Files["ch/memory-ranges"],
			HostBytes:         runtimeHostBytes(manifest.Shape),
		})
		return allocErr
	}); err != nil {
		return err
	}

	if err := s.startClonedVM(ctx, vm, snap, manifest); err != nil {
		_ = s.markVMDeletingAndCleanup(context.Background(), vm)
		return err
	}
	if err := s.persistVMRunning(ctx, vm, types.PolicyModeNone, nil); err != nil {
		_ = s.markVMDeletingAndCleanup(context.Background(), vm)
		return err
	}
	return nil
}

func (s *Service) retireWarmVM(ctx context.Context, vm VMRecord) error {
	var retired bool
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		affected, err := dbgen.New(tx).MarkWarmVMDeleting(ctx, vm.ID)
		if err != nil {
			return err
		}
		retired = affected == 1
		return nil
	}); err != nil {
		return err
	}
	if !retired {
		return nil
	}
	return s.cleanupVM(ctx, vm)
}
