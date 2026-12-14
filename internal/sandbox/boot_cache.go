package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/types"
)

func bootCacheKey(imageDigest string, shape types.Shape) string {
	return fmt.Sprintf("%s/%dx%dx%d", imageDigest, shape.VCPUs, shape.MemoryMiB, shape.DiskMiB)
}

func (s *Service) bootCacheWanted(poolKey string) bool {
	for _, target := range s.warmTargets {
		if target.Target > 0 && target.Image != "" && bootCacheKey(target.Image, target.Shape) == poolKey {
			return true
		}
	}
	return false
}

type warmBacking struct {
	snap     dbgen.Snapshot
	manifest SnapshotManifest
	release  func()
}

var errInvalidBootCache = errors.New("invalid boot cache")

// probeBootCache pins under the writer lock, then validates the on-disk manifest
// outside SQLite. Only maintenance may act on a confirmed invalid mapping.
func (s *Service) probeBootCache(ctx context.Context, digest string, shape types.Shape) (warmBacking, error) {
	key := bootCacheKey(digest, shape)
	var b warmBacking
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		snap, err := dbgen.New(tx).GetBootCacheSnapshot(ctx, key)
		if err != nil {
			return err
		}
		b.snap = snap
		if snap.State != "ready" || snap.TenantID != "" || snap.ImageDigest != digest || snapshotShape(snap) != shape {
			return errInvalidBootCache
		}
		b.release = s.snapshots.Pin(snap.ID)
		return nil
	})
	if err == nil {
		b.manifest, err = s.loadManifest(b.snap)
		if err == nil && (b.manifest.Compatibility != s.backend.Compatibility() || !b.manifest.HasGuestFeature(snapshot.GuestFeatureWorkloadFreezer)) {
			err = ErrIncompatible
		}
		if err == nil {
			err = storage.VerifyRestoreSourceIdentity(storage.SnapshotSource{
				Path:        s.snapshots.Dir(b.snap.ID),
				Directory:   b.manifest.Directory,
				Files:       b.manifest.Files,
				FileStats:   b.manifest.FileStats,
				MemoryBytes: uint64(shape.MemoryMiB) << 20,
			})
		}
		if err == nil {
			return b, nil
		}
		if !fsx.IsTransientIOError(err) {
			err = fmt.Errorf("%w: %w", errInvalidBootCache, err)
		}
	}
	if b.release != nil {
		b.release()
		b.release = nil
	}
	return b, err
}

// The probe already matched image and shape to the request. Recompute the
// exact key from that immutable candidate and require the same row and digest.
func (s *Service) recheckBootCache(ctx context.Context, tx *sql.Tx, expected dbgen.Snapshot) error {
	key := bootCacheKey(expected.ImageDigest, snapshotShape(expected))
	current, err := dbgen.New(tx).GetBootCacheSnapshot(ctx, key)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if !s.bootCacheWanted(key) || current != expected || current.State != "ready" || current.TenantID != "" {
		return ErrNotFound
	}
	return nil
}

func (s *Service) retireUnwantedBootCaches(ctx context.Context) error {
	rows, err := dbgen.New(s.database).ListBootCaches(ctx)
	if err != nil {
		return err
	}
	var result error
	for _, row := range rows {
		if !s.bootCacheWanted(row.PoolKey) {
			result = errors.Join(result, s.retireBootCache(ctx, row.PoolKey, row.SnapshotID))
		}
	}
	return result
}

// The mapping, its unclaimed VMs and the last durable reference change in
// one transaction. A concurrent replacement makes the probe result obsolete.
func (s *Service) retireBootCache(ctx context.Context, key, id string) error {
	var vms []VMRecord
	var retired bool
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		n, err := q.DeleteBootCache(ctx, dbgen.DeleteBootCacheParams{
			PoolKey:    key,
			SnapshotID: id,
		})
		if err != nil || n == 0 {
			return err
		}
		rows, err := q.ListAllWarmVMs(ctx)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row.BackingSnapshotID != id || row.SandboxID != "" {
				continue
			}
			if err := store.RequireOne(q.MarkWarmVMDeleting(ctx, row.ID)); err != nil {
				return err
			}
			vm, err := decodeVMRow(row)
			if err != nil {
				return err
			}
			vms = append(vms, vm)
		}
		retired, err = s.retireSnapshotIfUnusedInTx(ctx, tx, id, true)
		return err
	})
	if err != nil {
		return err
	}
	for _, vm := range vms {
		if err := s.cleanupVM(ctx, vm); err != nil {
			slog.Warn("silo deferred retired warm VM cleanup", "vm", vm.ID, errs.LogAttr(err))
		}
	}
	if retired {
		s.cleanupRetired(ctx, id)
	}
	return nil
}

func (s *Service) buildBootCache(ctx context.Context, target WarmTarget) error {
	if s.guest == nil {
		return nil
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.dataDir, target.Image); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return errs.Mark(err, ErrIncompatible, "sandbox.boot_cache.load_image", slog.String("image", target.Image))
	}
	key := bootCacheKey(target.Image, target.Shape)
	var vm VMRecord
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if _, err := dbgen.New(tx).GetBootCacheSnapshot(ctx, key); !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var err error
		vm, err = s.allocateVMInTx(ctx, tx, vmAllocParams{
			Purpose:     "build",
			ImageDigest: target.Image,
			Shape:       target.Shape,
			HostBytes:   runtimeHostBytes(target.Shape),
		})
		return err
	})
	if err != nil || vm.ID == "" {
		return err
	}
	defer func() {
		if err := s.markVMDeletingAndCleanup(context.Background(), vm); err != nil {
			slog.Warn("silo deferred boot cache build VM cleanup", "vm", vm.ID, errs.LogAttr(err))
		}
	}()
	if err := s.prepareBuildTemplate(ctx, vm, ""); err != nil {
		return err
	}
	captured, err := s.captureVM(ctx, captureParams{
		VM:      vm,
		PoolKey: key,
	})
	if err != nil {
		return err
	}
	captured.ReleasePin()
	return nil
}
