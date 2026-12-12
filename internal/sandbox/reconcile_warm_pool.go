package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/types"
)

type warmTargetKey struct {
	Shape      types.Shape
	Image      string
	TemplateID string
}

type warmPoolKey struct {
	Shape      types.Shape
	SnapshotID string
}

// ValidateWarmTargets validates configured warm-pool targets before startup.
// Only images and tenant templates may seed a warm pool; goldens and
// checkpoints are rejected so operators cannot pin state-specific copies.
func ValidateWarmTargets(targets []WarmTarget, maxWarm int) error {
	seen := map[warmTargetKey]bool{}
	for _, t := range targets {
		if (t.Image == "") == (t.TemplateID == "") {
			return errors.New("warm target requires exactly one of image or template")
		}
		if t.Image != "" && !strings.HasPrefix(t.Image, "sha256:") {
			return fmt.Errorf("warm target image %q must be an OCI digest", t.Image)
		}
		if t.TemplateID != "" && !snapshot.IsTemplateID(t.TemplateID) {
			return fmt.Errorf("warm target template %q must be a tpl-* id", t.TemplateID)
		}
		if err := validateShape(t.Shape); err != nil {
			return fmt.Errorf("warm target shape %dx%dx%d invalid: %w", t.Shape.VCPUs, t.Shape.MemoryMiB, t.Shape.DiskMiB, err)
		}
		if t.Target < 0 || t.Target > maxWarm {
			return fmt.Errorf("warm target %d exceeds bound %d", t.Target, maxWarm)
		}
		key := warmTargetKey{
			Shape:      t.Shape,
			Image:      t.Image,
			TemplateID: t.TemplateID,
		}
		if seen[key] {
			return fmt.Errorf("duplicate warm target for shape %dx%dx%d image %q template %q",
				t.Shape.VCPUs, t.Shape.MemoryMiB, t.Shape.DiskMiB, t.Image, t.TemplateID)
		}
		seen[key] = true
	}
	return nil
}

type warmReconcileContext struct {
	q                 *dbgen.Queries
	now               time.Time
	desired           map[warmPoolKey]int
	resolvedSnapshots []string
	byTarget          map[warmPoolKey][]dbgen.Vm
}

// MaintainWarmPool reconciles active warm VMs against configured WarmTargets:
// excess or obsolete warm VMs and goldens no target covers any more are retired
// first, any (image, shape) target missing its golden builds one once, and
// missing warm VMs are cloned from the golden or template with network disabled
// and zero tenant credentials.
func (s *Service) MaintainWarmPool(ctx context.Context) error {
	if s.admissionGate.Draining() {
		return nil
	}
	if err := s.admissionGate.Check(); err != nil {
		return err
	}

	rc := &warmReconcileContext{
		q:   dbgen.New(s.database),
		now: time.Now().UTC(),
	}
	if err := s.resolveDesiredWarmTargets(ctx, rc); err != nil {
		return err
	}
	existing, err := rc.q.ListAllWarmVMs(ctx)
	if err != nil {
		return err
	}

	retire := s.classifyWarmVMs(ctx, rc, existing)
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
	return errors.Join(result, s.retireUnwantedGoldens(ctx), s.refillConfiguredWarmTargets(ctx, rc))
}

func (s *Service) resolveDesiredWarmTargets(ctx context.Context, rc *warmReconcileContext) error {
	rc.desired = make(map[warmPoolKey]int, len(s.warmTargets))
	rc.resolvedSnapshots = make([]string, len(s.warmTargets))
	for i, t := range s.warmTargets {
		if t.Target <= 0 {
			continue
		}
		snapID := t.TemplateID
		if t.Image != "" {
			snap, err := rc.q.GetReadyPoolGolden(ctx, snapshot.PoolKey(t.Image, t.Shape))
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err == nil {
				snapID = snap.ID
			}
		}
		if snapID == "" {
			continue
		}
		rc.resolvedSnapshots[i] = snapID
		key := warmPoolKey{
			Shape:      t.Shape,
			SnapshotID: snapID,
		}
		if t.Target > rc.desired[key] {
			rc.desired[key] = t.Target
		}
	}
	return nil
}

func (s *Service) classifyWarmVMs(ctx context.Context, rc *warmReconcileContext, existing []dbgen.Vm) []dbgen.Vm {
	rc.byTarget = map[warmPoolKey][]dbgen.Vm{}
	var retire []dbgen.Vm
	for _, row := range existing {
		key := warmPoolKey{
			Shape: types.Shape{
				VCPUs:     int(row.Vcpus),
				MemoryMiB: row.MemoryMib,
				DiskMiB:   row.DiskMib,
			},
			SnapshotID: row.BackingSnapshotID,
		}
		want, configured := rc.desired[key]
		if !configured {
			retire = append(retire, row)
			continue
		}
		snap, snapErr := rc.q.GetSnapshot(ctx, row.BackingSnapshotID)
		if snapErr != nil || !warmSnapshotUsable(snap, rc.now) || !s.snapshotMatchesShape(snap, key.Shape) || len(rc.byTarget[key]) >= want {
			retire = append(retire, row)
			continue
		}
		rc.byTarget[key] = append(rc.byTarget[key], row)
	}
	return retire
}

func (s *Service) refillConfiguredWarmTargets(ctx context.Context, rc *warmReconcileContext) error {
	var result error
	refilled := map[warmPoolKey]bool{}
	for i, target := range s.warmTargets {
		if target.Target <= 0 {
			continue
		}
		if ctx.Err() != nil || s.admissionGate.Draining() {
			return result
		}
		snapID := rc.resolvedSnapshots[i]
		if snapID == "" && target.Image != "" {
			var buildErr error
			snapID, buildErr = s.buildPoolGoldenSnapshot(ctx, target.Image, target.Shape)
			if buildErr != nil {
				if !errors.Is(buildErr, ErrCapacityExhausted) {
					result = errors.Join(result, buildErr)
				}
				continue
			}
			if snapID == "" {
				continue
			}
		}
		key := warmPoolKey{
			Shape:      target.Shape,
			SnapshotID: snapID,
		}
		want := max(rc.desired[key], target.Target)
		rc.desired[key] = want
		if refilled[key] || len(rc.byTarget[key]) >= want {
			continue
		}
		refilled[key] = true
		resolved := WarmTarget{
			Shape:  target.Shape,
			Target: want,
		}
		if target.Image != "" {
			resolved.Image = target.Image
		} else {
			resolved.TemplateID = target.TemplateID
		}
		if err := s.refillWarmTarget(ctx, resolved, snapID, len(rc.byTarget[key]), rc.now); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

// retireUnwantedGoldens drops system goldens that no configured target covers
// any more. Goldens are a cache of the warm-pool configuration and carry no
// operator-facing lifecycle of their own: an (image, shape) target existing
// creates one, the target disappearing retires it.
func (s *Service) retireUnwantedGoldens(ctx context.Context) error {
	wanted := make(map[string]bool, len(s.warmTargets))
	for _, target := range s.warmTargets {
		if target.Target > 0 && target.Image != "" {
			wanted[snapshot.PoolKey(target.Image, target.Shape)] = true
		}
	}
	rows, err := dbgen.New(s.database).ListPoolGoldens(ctx)
	if err != nil {
		return err
	}
	var result error
	for _, row := range rows {
		if wanted[row.PoolKey] || row.State == "deleting" {
			continue
		}
		if err := s.retireGolden(ctx, row); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

// retireGolden tombstones one system golden and reclaims its files unless an
// in-flight clone still pins them; background GC finishes the deferred case.
func (s *Service) retireGolden(ctx context.Context, row dbgen.Snapshot) error {
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		_, markErr := dbgen.New(tx).MarkSnapshotDeleting(ctx, row.ID)
		return markErr
	}); err != nil {
		return err
	}
	slog.Info("silo retired unused warm pool golden", "golden", row.ID, "pool_key", row.PoolKey)
	if _, err := s.cleanupSnapshot(ctx, row); err != nil {
		slog.Warn("silo deferred retired golden cleanup", "golden", row.ID, errs.LogAttr(err))
	}
	return nil
}

// buildPoolGoldenSnapshot performs the one-time canonical build of a system
// golden (tenant_id=”, source_sandbox_id=”) for an (image, shape) warm-pool
// key. Subsequent MaintainWarmPool passes reuse the durable snapshot.
func (s *Service) buildPoolGoldenSnapshot(ctx context.Context, imageDigest string, shape types.Shape) (string, error) {
	if s.guest == nil {
		slog.Warn("silo skipped warm golden build: guest client unavailable", "image", imageDigest)
		return "", nil
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.dataDir, imageDigest); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			slog.Warn("silo skipped warm golden build: image not ready", "image", imageDigest)
			return "", nil
		}
		return "", errs.Mark(err, ErrIncompatible, "sandbox.warm_golden.load_image", slog.String("image", imageDigest))
	}

	poolKey := snapshot.PoolKey(imageDigest, shape)
	var vm VMRecord
	if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		var allocErr error
		vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:    "",
			Purpose:     "build",
			ImageDigest: imageDigest,
			Shape:       shape,
			HostBytes:   runtimeHostBytes(shape),
		})
		return allocErr
	}); err != nil {
		return "", err
	}
	defer func() {
		if cleanErr := s.markVMDeletingAndCleanup(context.Background(), vm); cleanErr != nil {
			slog.Warn("silo deferred warm golden build VM cleanup", "vm", vm.ID, errs.LogAttr(cleanErr))
		}
	}()

	if err := s.prepareBuildTemplate(ctx, vm, ""); err != nil {
		return "", err
	}
	captured, err := s.captureVM(ctx, captureParams{
		VM:              vm,
		TenantID:        "",
		SourceSandboxID: "",
		PoolKey:         poolKey,
		Kind:            snapshot.KindGolden,
		Published:       false,
		CheckQuota:      false,
		ResumeAfter:     false,
	})
	if err != nil {
		// Handle concurrent creation race on snapshots_by_pool_key.
		if existing, lookupErr := dbgen.New(s.database).GetReadyPoolGolden(ctx, poolKey); lookupErr == nil {
			return existing.ID, nil
		}
		return "", err
	}
	captured.ReleasePin()
	slog.Info("silo built one-time warm pool golden snapshot",
		"snapshot", captured.Snapshot.ID,
		"image", imageDigest,
		"vcpus", shape.VCPUs,
		"memory_mib", shape.MemoryMiB,
		"disk_mib", shape.DiskMiB,
	)
	return captured.Snapshot.ID, nil
}

// refillWarmTarget tops the pool up to target.Target VMs cloned from snapID.
func (s *Service) refillWarmTarget(ctx context.Context, target WarmTarget, snapID string, have int, now time.Time) error {
	// Pin before reading so concurrent expiry GC or template deletion cannot
	// remove the snapshot files while warm VMs are being cloned from it.
	releasePin := s.snapshots.Pin(snapID)
	defer releasePin()

	snap, err := dbgen.New(s.database).GetSnapshot(ctx, snapID)
	if err != nil || !warmSnapshotUsable(snap, now) {
		return nil
	}
	manifest, err := s.snapshots.LoadManifest(snap.ID, snap.ManifestSha256)
	if err != nil {
		return nil
	}
	if manifest.Shape != target.Shape {
		slog.Warn("silo skipped warm target with shape mismatch",
			"snapshot", snapID,
			"target_vcpus", target.Shape.VCPUs,
			"target_memory_mib", target.Shape.MemoryMiB,
			"target_disk_mib", target.Shape.DiskMiB,
			"snapshot_vcpus", manifest.Shape.VCPUs,
			"snapshot_memory_mib", manifest.Shape.MemoryMiB,
			"snapshot_disk_mib", manifest.Shape.DiskMiB,
		)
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

func (s *Service) snapshotMatchesShape(snap dbgen.Snapshot, shape types.Shape) bool {
	manifest, err := s.snapshots.LoadManifest(snap.ID, snap.ManifestSha256)
	return err == nil && manifest.Shape == shape
}

func (s *Service) refillOneWarmVM(ctx context.Context, target WarmTarget, snap dbgen.Snapshot, manifest SnapshotManifest) error {
	var vm VMRecord
	if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		var allocErr error
		vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:          "",
			Purpose:           "warm",
			ImageDigest:       manifest.Image,
			Shape:             target.Shape,
			BackingSnapshotID: snap.ID,
			HostBytes:         runtimeHostBytes(target.Shape),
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
