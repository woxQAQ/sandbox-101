package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/storage"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/tenant"
)

type captureParams struct {
	VM              VMRecord
	TenantID        string
	SourceSandboxID string
	Published       bool
	SkipContentHash bool
	TTLSeconds      int64
	CheckQuota      bool
	ResumeAfter     bool
	Guard           *idemGuard
}

type captureResult struct {
	Snapshot   dbgen.Snapshot
	Manifest   SnapshotManifest
	ReleasePin func()
}

// captureVM pauses vm, captures VMM state and writable disk inside the host
// isolated CaptureBoundary, seals and atomically publishes the snapshot under
// <stateDir>/snapshots/<snapID>, and commits its ready DB record.
//
// The returned snapshot stays pinned in s.pins until the caller invokes
// result.ReleasePin, preventing background GC from collecting an unpublished
// snapshot before Pause or Fork finishes adopting it.
func (s *Service) captureVM(ctx context.Context, params captureParams) (result captureResult, err error) {
	vm := params.VM
	snapID := newID("snap-")
	opID := newID("op-")
	snapDir := filepath.Join(s.stateDir, "snapshots", snapID)
	rawDir := filepath.Join(vm.Directory, "capture", opID)
	storageMiB := snapshotStorageMiB(vm.Shape)
	estHostBytes := (storageMiB << 20) + (64 << 20)
	now := time.Now().UTC()
	publishedInt := int64(0)
	expiresAt := ""
	if params.Published {
		publishedInt = 1
		expiresAt = snapshotExpiresAt(now, params.TTLSeconds)
	}

	releasePin := s.pins.Acquire(snapID)
	transferPin := false
	defer func() {
		if !transferPin {
			releasePin()
		}
	}()

	if err = store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if params.CheckQuota {
			if err := tenant.CheckBudget(ctx, tx, params.TenantID, tenant.Usage{
				StorageMiB: storageMiB,
			}); err != nil {
				return err
			}
		}
		if err := s.checkHostBudgetInTx(ctx, tx, HostBound{
			Bytes: estHostBytes,
		}); err != nil {
			return err
		}
		if err := store.RequireOne(dbgen.New(tx).InsertSnapshot(ctx, dbgen.InsertSnapshotParams{
			ID:              snapID,
			TenantID:        params.TenantID,
			SourceSandboxID: params.SourceSandboxID,
			State:           "capturing",
			Published:       publishedInt,
			Directory:       snapDir,
			RawDir:          rawDir,
			Manifest:        nil,
			StorageMib:      storageMiB,
			HostBytes:       estHostBytes,
			ExpiresAt:       expiresAt,
			CreatedAt:       now.Format(time.RFC3339Nano),
		})); err != nil {
			return err
		}
		params.Guard.MarkMutated()
		return nil
	}); err != nil {
		return captureResult{}, err
	}

	cleanupFailed := func() {
		bg := context.Background()
		if markErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).MarkSnapshotDeleting(bg, snapID)
			return err
		}); markErr != nil {
			slog.Warn("silo failed to mark aborted capture snapshot deleting", "snapshot", snapID, errs.LogAttr(markErr))
		}
		errRaw := storage.SafeRemoveTree(bg, filepath.Join(s.stateDir, "vms"), rawDir)
		errFinal := storage.SafeRemoveTree(bg, filepath.Join(s.stateDir, "snapshots"), snapDir)
		if errRaw == nil && errFinal == nil {
			if delErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
				_, err := dbgen.New(tx).DeleteSnapshot(bg, snapID)
				return err
			}); delErr != nil {
				slog.Warn("silo failed to delete aborted capture snapshot row", "snapshot", snapID, errs.LogAttr(delErr))
			}
		} else if cleanErr := errs.Join("sandbox.capture.cleanup", []error{errRaw, errFinal}, slog.String("snapshot", snapID)); cleanErr != nil {
			slog.Warn("silo deferred aborted capture snapshot cleanup", "snapshot", snapID, errs.LogAttr(cleanErr))
		}
	}

	resource := vm.Resource(s.stateDir)
	if err = os.MkdirAll(filepath.Join(resource.Dir, "capture"), 0o711); err != nil {
		cleanupFailed()
		return captureResult{}, err
	}
	boundary, err := storage.PrepareCapture(resource, opID)
	if err != nil {
		cleanupFailed()
		return captureResult{}, err
	}
	captureLeaf := filepath.Join(boundary.Path, "ch")
	type captureWriterPreparer interface {
		PrepareCaptureWriter(resource hosttypes.Resource, dst string) error
	}
	if preparer, ok := s.backend.(captureWriterPreparer); ok {
		if err = preparer.PrepareCaptureWriter(resource, captureLeaf); err != nil {
			cleanupFailed()
			return captureResult{}, err
		}
	}

	if err = s.fault("capture.pause"); err != nil {
		cleanupFailed()
		return captureResult{}, err
	}
	if err = s.backend.Pause(ctx, resource); err != nil {
		cleanupFailed()
		return captureResult{}, err
	}
	paused := true
	unpause := func() error {
		if !paused {
			return nil
		}
		paused = false
		return s.backend.Unpause(context.WithoutCancel(ctx), resource)
	}
	defer func() {
		if paused && (params.ResumeAfter || err != nil) {
			_ = unpause()
		}
	}()

	if err = s.fault("capture.vm"); err != nil {
		cleanupFailed()
		return captureResult{}, err
	}
	if err = s.backend.Capture(ctx, resource, captureLeaf); err != nil {
		cleanupFailed()
		return captureResult{}, err
	}
	diskDest := filepath.Join(boundary.Path, "publication", "disk.raw")
	diskReflinked, err := fsutil.CopyFileReflink(resource.Disk, diskDest, 0o600)
	if err != nil {
		cleanupFailed()
		return captureResult{}, err
	}
	if params.ResumeAfter {
		if err = unpause(); err != nil {
			cleanupFailed()
			return captureResult{}, err
		}
	}

	matReport, err := boundary.MaterializeWithReport(vm.Shape.MemoryMiB)
	if err != nil {
		cleanupFailed()
		return captureResult{}, err
	}
	pubDir := filepath.Join(boundary.Path, "publication")
	if err = storage.ValidateCOWTopology(filepath.Join(pubDir, "ch"), uint64(vm.Shape.MemoryMiB)<<20); err != nil {
		cleanupFailed()
		return captureResult{}, errs.Mark(err, ErrIncompatible, "sandbox.capture.validate_cow", slog.String("snapshot", snapID))
	}
	var files map[string]string
	if !params.SkipContentHash {
		files, err = storage.HashSnapshotTree(pubDir)
		if err != nil {
			cleanupFailed()
			return captureResult{}, err
		}
		if !storage.CompleteCaptureFiles(files) {
			cleanupFailed()
			return captureResult{}, errs.Fail(ErrIncompatible, "sandbox.capture.incomplete_artifacts", slog.String("snapshot", snapID))
		}
	}
	if err = storage.SealTree(pubDir); err != nil {
		cleanupFailed()
		return captureResult{}, fmt.Errorf("seal snapshot payloads %s: %w", snapID, err)
	}
	fileStats, err := storage.StatCaptureFiles(pubDir)
	if err != nil {
		cleanupFailed()
		return captureResult{}, fmt.Errorf("stat snapshot payloads %s: %w", snapID, err)
	}
	if !storage.CompleteCaptureFileStats(fileStats) {
		cleanupFailed()
		return captureResult{}, errs.Fail(ErrIncompatible, "sandbox.capture.incomplete_artifacts", slog.String("snapshot", snapID))
	}

	manifest := SnapshotManifest{
		Format:        1,
		ID:            snapID,
		TenantID:      params.TenantID,
		Image:         vm.ImageDigest,
		Shape:         vm.Shape,
		Compatibility: s.backend.Compatibility(),
		Directory:     boundary.SnapshotDirIdentity,
		Files:         files,
		FileStats:     fileStats,
		CreatedAt:     now,
	}
	manifestBytes := store.MarshalDoc(manifest)
	if err = boundary.SealPublication(pubDir, manifestBytes); err != nil {
		cleanupFailed()
		return captureResult{}, fmt.Errorf("seal snapshot %s: %w", snapID, err)
	}
	if err = os.MkdirAll(filepath.Join(s.stateDir, "snapshots"), 0o700); err != nil {
		cleanupFailed()
		return captureResult{}, fmt.Errorf("ensure snapshots dir: %w", err)
	}
	if err = boundary.Publish(snapDir); err != nil {
		cleanupFailed()
		return captureResult{}, fmt.Errorf("publish snapshot %s: %w", snapID, err)
	}
	actualBytes := snapshotDirBytes(snapDir)
	if err = store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).MarkSnapshotReady(ctx, dbgen.MarkSnapshotReadyParams{
			Published: publishedInt,
			Manifest:  manifestBytes,
			HostBytes: actualBytes,
			ID:        snapID,
		}))
	}); err != nil {
		cleanupFailed()
		return captureResult{}, err
	}

	// Best-effort removal of raw capture directory once snapshot is published.
	// Remove rawDir before FIEMAP inspection so temporary raw CH artifacts do
	// not inflate FIEMAP_EXTENT_SHARED counts on the published snapshot.
	_ = storage.SafeRemoveTree(ctx, filepath.Join(s.stateDir, "vms"), rawDir)

	logCaptureStorageStats(captureStorageReport{
		snapshotID:      snapID,
		vmID:            vm.ID,
		snapDir:         snapDir,
		diskReflinked:   diskReflinked,
		memoryReflinked: matReport.MemoryReflinked(),
	})

	row, err := dbgen.New(s.database).GetSnapshot(ctx, snapID)
	if err != nil {
		return captureResult{}, err
	}
	transferPin = true
	return captureResult{
		Snapshot:   row,
		Manifest:   manifest,
		ReleasePin: releasePin,
	}, nil
}

// cleanupSnapshot removes an unreferenced deleting/unpublished snapshot from
// disk and SQLite. It refuses deletion while in-process clone pins or
// non-terminated paused sandboxes still reference the snapshot. Running VMs
// retain their own POSIX hardlink to memory-ranges and stay independent.
func (s *Service) cleanupSnapshot(ctx context.Context, snap dbgen.Snapshot) (bool, error) {
	if s.pins.Pinned(snap.ID) {
		return false, nil
	}
	inUse, err := store.WithReadTx(ctx, s.database, func(tx *sql.Tx) (bool, error) {
		sbCount, err := dbgen.New(tx).CountSandboxesUsingSnapshot(ctx, snap.ID)
		if err != nil {
			return false, err
		}
		return sbCount > 0, nil
	})
	if err != nil {
		return false, err
	}
	if inUse {
		return false, nil
	}
	if snap.RawDir != "" {
		if err := storage.SafeRemoveTree(ctx, filepath.Join(s.stateDir, "vms"), snap.RawDir); err != nil {
			return false, err
		}
	}
	if snap.Directory != "" {
		if err := storage.SafeRemoveTree(ctx, filepath.Join(s.stateDir, "snapshots"), snap.Directory); err != nil {
			return false, err
		}
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snap.ID)
		if err != nil {
			return err
		}
		if sbCount > 0 || s.pins.Pinned(snap.ID) {
			return ErrConflict
		}
		_, err = q.DeleteSnapshot(ctx, snap.ID)
		return err
	}); err != nil {
		if errors.Is(err, ErrConflict) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

type captureStorageReport struct {
	snapshotID      string
	vmID            string
	snapDir         string
	diskReflinked   bool
	memoryReflinked bool
}

func logCaptureStorageStats(report captureStorageReport) {
	if !report.diskReflinked || !report.memoryReflinked {
		slog.Warn(
			"silo snapshot capture fell back from reflink to sparse copy",
			"snapshot", report.snapshotID,
			"vm", report.vmID,
			"disk_reflinked", report.diskReflinked,
			"memory_materialize_reflinked", report.memoryReflinked,
		)
	}
	memStats, memErr := fsutil.InspectFileExtents(filepath.Join(report.snapDir, "ch", "memory-ranges"))
	diskStats, diskErr := fsutil.InspectFileExtents(filepath.Join(report.snapDir, "disk.raw"))
	attrs := []any{
		"snapshot",
		report.snapshotID,
		"vm",
		report.vmID,
		"disk_reflinked",
		report.diskReflinked,
		"memory_materialize_reflinked",
		report.memoryReflinked,
	}
	if memErr == nil {
		attrs = append(attrs,
			"memory_logical_bytes", memStats.LogicalBytes,
			"memory_allocated_bytes", memStats.AllocatedBytes,
			"memory_shared_bytes", memStats.SharedBytes,
			"memory_exclusive_bytes", memStats.ExclusiveBytes,
			"memory_exclusive_ratio", memStats.ExclusiveRatio(),
			"memory_fiemap_ok", memStats.FIEMAPOK,
		)
	} else {
		attrs = append(attrs, "memory_extent_error", memErr.Error())
	}
	if diskErr == nil {
		attrs = append(attrs,
			"disk_logical_bytes", diskStats.LogicalBytes,
			"disk_allocated_bytes", diskStats.AllocatedBytes,
			"disk_shared_bytes", diskStats.SharedBytes,
			"disk_exclusive_bytes", diskStats.ExclusiveBytes,
			"disk_exclusive_ratio", diskStats.ExclusiveRatio(),
			"disk_fiemap_ok", diskStats.FIEMAPOK,
		)
	} else {
		attrs = append(attrs, "disk_extent_error", diskErr.Error())
	}
	slog.Info("silo snapshot capture storage reuse", attrs...)
}

func snapshotDirBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, statErr := d.Info(); statErr == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total
}
