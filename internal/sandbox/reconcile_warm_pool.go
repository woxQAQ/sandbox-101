package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/types"
)

// WarmTarget configures the desired ready warm VM count for one image or one
// tenant template. Image targets build a system boot cache on
// first pool refill and clone subsequent warm VMs from it; template targets
// clone directly from the tenant-owned template.
type WarmTarget struct {
	Shape      types.Shape `json:"shape" yaml:"shape" mapstructure:"shape"`
	Image      string      `json:"image,omitempty" yaml:"image,omitempty" mapstructure:"image"`
	TemplateID string      `json:"template,omitempty" yaml:"template,omitempty" mapstructure:"template"`
	Target     int         `json:"target" yaml:"target" mapstructure:"target"`
}

// ValidateWarmTargets validates configured warm-pool targets before startup.
func ValidateWarmTargets(targets []WarmTarget, maxWarm int) error {
	seen := map[WarmTarget]bool{}
	for _, t := range targets {
		if (t.Image == "") == (t.TemplateID == "") {
			return errors.New("warm target requires exactly one of image or template")
		}
		if t.Image != "" && !strings.HasPrefix(t.Image, "sha256:") {
			return fmt.Errorf("warm target image %q must be an OCI digest", t.Image)
		}
		if t.TemplateID != "" && !strings.HasPrefix(t.TemplateID, "tpl-") {
			return fmt.Errorf("warm target template %q must be a tpl-* id", t.TemplateID)
		}
		if err := validateShape(t.Shape); err != nil {
			return fmt.Errorf("warm target shape %dx%dx%d invalid: %w", t.Shape.VCPUs, t.Shape.MemoryMiB, t.Shape.DiskMiB, err)
		}
		if t.Target < 0 || t.Target > maxWarm {
			return fmt.Errorf("warm target %d exceeds bound %d", t.Target, maxWarm)
		}
		t.Target = 0
		if seen[t] {
			return fmt.Errorf("duplicate warm target for shape %dx%dx%d image %q template %q",
				t.Shape.VCPUs, t.Shape.MemoryMiB, t.Shape.DiskMiB, t.Image, t.TemplateID)
		}
		seen[t] = true
	}
	return nil
}

type warmDemand struct {
	target  WarmTarget
	backing warmBacking
	have    int
}

func (d *warmDemand) release() {
	if d.backing.release != nil {
		d.backing.release()
		d.backing = warmBacking{}
	}
}

// MaintainWarmPool validates backings before counting capacity. Retire excess
// VMs first so their slots are available to builds and refills in this pass.
func (s *Service) MaintainWarmPool(ctx context.Context) error {
	if s.admissionGate.Draining() {
		return nil
	}
	if err := s.admissionGate.Check(); err != nil {
		return err
	}
	// Maintenance is the sole builder. Coalesce overlapping passes before
	// either can allocate a build VM or count the same deficit twice.
	unlock := s.lifecycleLocks.TryLock("warm-pool")
	if unlock == nil {
		return nil
	}
	defer unlock()
	if err := s.retireUnwantedBootCaches(ctx); err != nil {
		return err
	}
	wanted := make(map[string]*warmDemand)
	preserve := make(map[string]bool)
	var refill []*warmDemand
	for _, target := range s.warmTargets {
		if target.Target <= 0 {
			continue
		}
		backing, err := s.resolveWarmBacking(ctx, target)
		switch {
		case err == nil:
			// Each template owns a separate capture, and validated image targets
			// have distinct boot cache keys.
			demand := &warmDemand{
				target:  target,
				backing: backing,
			}
			defer demand.release() // Cover early exits before this target is processed.
			wanted[backing.snap.ID] = demand
			refill = append(refill, demand)
		case errors.Is(err, errInvalidBootCache):
			key := bootCacheKey(target.Image, target.Shape)
			slog.Warn("silo retiring invalid boot cache", "pool_key", key, errs.LogAttr(err))
			if err := s.retireBootCache(ctx, key, backing.snap.ID); err != nil {
				return err
			}
			refill = append(refill, &warmDemand{
				target: target,
			})
		case errors.Is(err, sql.ErrNoRows), errors.Is(err, ErrNotFound):
			if target.Image != "" {
				refill = append(refill, &warmDemand{
					target: target,
				})
			}
		case target.TemplateID != "" && errors.Is(err, ErrIncompatible):
			slog.Warn("silo skipped incompatible warm template", "template", target.TemplateID, errs.LogAttr(err))
		default:
			if backing.snap.ID == "" {
				return err
			}
			preserve[backing.snap.ID] = true
			slog.Warn("silo deferred warm target validation", "snapshot", backing.snap.ID, errs.LogAttr(err))
		}
	}
	result := s.retireExcessWarmVMs(ctx, wanted, preserve)
	for _, demand := range refill {
		if demand.have >= demand.target.Target {
			demand.release()
			continue
		}
		if ctx.Err() != nil || s.admissionGate.Draining() {
			return errors.Join(result, ctx.Err())
		}
		err := s.refillWarmTarget(ctx, demand.target, demand.backing)
		demand.release()
		if err != nil && !errors.Is(err, ErrCapacityExhausted) && !errors.Is(err, ErrNotFound) {
			result = errors.Join(result, err)
		}
	}
	return result
}

func (s *Service) retireExcessWarmVMs(ctx context.Context, wanted map[string]*warmDemand, preserve map[string]bool) error {
	var result error
	rows, err := dbgen.New(s.database).ListAllWarmVMs(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		id := row.BackingSnapshotID
		if preserve[id] {
			continue
		}
		demand := wanted[id]
		if demand != nil && demand.have < demand.target.Target && warmVMMatches(row, id, demand.backing.snap.ImageDigest, demand.target.Shape) {
			demand.have++
			continue
		}
		vm, err := decodeVMRow(row)
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		if err := s.retireWarmVM(ctx, vm); err != nil {
			slog.Warn("silo deferred excess warm VM cleanup", "vm", vm.ID, errs.LogAttr(err))
		}
	}
	return result
}

func warmVMMatches(row dbgen.Vm, id, image string, shape types.Shape) bool {
	return row.Purpose == "warm" && row.TenantID == "" && row.SandboxID == "" && row.BackingSnapshotID == id &&
		row.ImageDigest == image && row.Vcpus == int64(shape.VCPUs) && row.MemoryMib == shape.MemoryMiB && row.DiskMib == shape.DiskMiB
}

func (s *Service) resolveWarmBacking(ctx context.Context, target WarmTarget) (warmBacking, error) {
	if target.Image != "" {
		return s.probeBootCache(ctx, target.Image, target.Shape)
	}
	// Node configuration names a globally unique template. The reservation
	// rechecks its resolved tenant as well as the template ID.
	var b warmBacking
	snap, manifest, release, err := s.pinSource(ctx, func(tx *sql.Tx) (dbgen.Snapshot, error) {
		row, err := getTemplate(ctx, dbgen.New(tx), auth.Principal{
			Root: true,
		}, target.TemplateID)
		// Keep the ID so a transient manifest I/O error preserves existing warm VMs.
		b.snap = row.Snapshot
		return row.Snapshot, err
	})
	if err != nil {
		return b, err
	}
	if snapshotShape(snap) != target.Shape ||
		manifest.Compatibility != s.backend.Compatibility() ||
		!manifest.HasGuestFeature(snapshot.GuestFeatureWorkloadFreezer) {
		release()
		return warmBacking{}, ErrIncompatible
	}
	return warmBacking{
		snap:     snap,
		manifest: manifest,
		release:  release,
	}, nil
}

func (s *Service) refillWarmTarget(ctx context.Context, target WarmTarget, b warmBacking) error {
	if b.release == nil {
		// Only missing or retired image caches reach refill without a pin.
		if err := s.buildBootCache(ctx, target); err != nil {
			return err
		}
		var err error
		b, err = s.resolveWarmBacking(ctx, target)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		defer b.release()
	}
	for range target.Target {
		if s.admissionGate.Draining() {
			return nil
		}
		added, err := s.refillOneWarmVM(ctx, target, b)
		if err != nil || !added {
			return err
		}
	}
	return nil
}

func (s *Service) recheckWarmBacking(ctx context.Context, tx *sql.Tx, target WarmTarget, snap dbgen.Snapshot) error {
	if target.TemplateID != "" {
		ref := resourceRef{
			kind: templateKind,
			id:   target.TemplateID,
		}
		return ref.recheck(ctx, tx, snap.TenantID, snap)
	}
	return s.recheckBootCache(ctx, tx, snap)
}

func (s *Service) refillOneWarmVM(ctx context.Context, target WarmTarget, b warmBacking) (bool, error) {
	var vm VMRecord
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if err := s.recheckWarmBacking(ctx, tx, target, b.snap); err != nil {
			return err
		}
		rows, err := dbgen.New(tx).ListWarmVMsForTarget(ctx, dbgen.ListWarmVMsForTargetParams{
			Vcpus:             b.snap.Vcpus,
			MemoryMib:         b.snap.MemoryMib,
			DiskMib:           b.snap.DiskMib,
			BackingSnapshotID: b.snap.ID,
		})
		if err != nil || len(rows) >= target.Target {
			return err
		}
		vm, err = s.allocateVMInTx(ctx, tx, vmAllocParams{
			Purpose:           "warm",
			ImageDigest:       b.snap.ImageDigest,
			Shape:             target.Shape,
			BackingSnapshotID: b.snap.ID,
			HostBytes:         runtimeHostBytes(target.Shape),
		})
		return err
	})
	if err != nil || vm.ID == "" {
		return false, err
	}
	if err := s.startClonedVM(ctx, vm, b.snap, b.manifest); err != nil {
		_ = s.markVMDeletingAndCleanup(context.Background(), vm)
		return false, err
	}
	// Never publish a VM whose backing was withdrawn during launch.
	err = store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		if err := s.recheckWarmBacking(ctx, tx, target, b.snap); err != nil {
			return err
		}
		q := dbgen.New(tx)
		row, err := q.GetVM(ctx, vm.ID)
		if err != nil {
			return err
		}
		if row.State != "creating" || !warmVMMatches(row, b.snap.ID, b.snap.ImageDigest, target.Shape) {
			return ErrNotFound
		}
		return updateVMRunningInTx(ctx, q, vm, types.PolicyModeNone, nil)
	})
	if err != nil {
		_ = s.retireWarmVM(context.Background(), vm)
		return false, err
	}
	return true, nil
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
