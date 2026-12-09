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

type capturePlan struct {
	params       captureParams
	snapID       string
	opID         string
	snapDir      string
	rawDir       string
	storageMiB   int64
	estHostBytes int64
	now          time.Time
	publishedInt int64
	expiresAt    string
}

func (s *Service) newCapturePlan(params captureParams) capturePlan {
	vm := params.VM
	snapID := newID("snap-")
	opID := newID("op-")
	storageMiB := snapshotStorageMiB(vm.Shape)
	now := time.Now().UTC()
	publishedInt := int64(0)
	expiresAt := ""
	if params.Published {
		publishedInt = 1
		expiresAt = snapshotExpiresAt(now, params.TTLSeconds)
	}
	return capturePlan{
		params:       params,
		snapID:       snapID,
		opID:         opID,
		snapDir:      filepath.Join(s.stateDir, "snapshots", snapID),
		rawDir:       filepath.Join(vm.Directory, "capture", opID),
		storageMiB:   storageMiB,
		estHostBytes: (storageMiB << 20) + (64 << 20),
		now:          now,
		publishedInt: publishedInt,
		expiresAt:    expiresAt,
	}
}

// captureVM pauses vm, captures VMM state and writable disk inside the host
// isolated CaptureBoundary, seals and atomically publishes the snapshot under
// <stateDir>/snapshots/<snapID>, and commits its ready DB record.
//
// The returned snapshot stays pinned in s.pins until the caller invokes
// result.ReleasePin, preventing background GC from collecting an unpublished
// snapshot before Pause or Fork finishes adopting it.
func (s *Service) captureVM(ctx context.Context, params captureParams) (result captureResult, err error) {
	plan := s.newCapturePlan(params)
	releasePin := s.pins.Acquire(plan.snapID)
	transferPin := false
	defer func() {
		if !transferPin {
			releasePin()
		}
	}()

	if err = s.reserveCaptureSnapshot(ctx, plan); err != nil {
		return captureResult{}, err
	}
	fail := func(cause error) (captureResult, error) {
		s.cleanupFailedCapture(plan)
		return captureResult{}, cause
	}

	resource := params.VM.Resource(s.stateDir)
	boundary, err := s.prepareCaptureBoundary(resource, plan.opID)
	if err != nil {
		return fail(err)
	}
	if err = s.fault("capture.pause"); err != nil {
		return fail(err)
	}
	if err = s.backend.Pause(ctx, resource); err != nil {
		return fail(err)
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

	diskReflinked, err := s.capturePausedArtifacts(ctx, resource, boundary)
	if err != nil {
		return fail(err)
	}
	if params.ResumeAfter {
		if err = unpause(); err != nil {
			return fail(err)
		}
	}

	manifest, err := s.finalizeCapturePublication(ctx, plan, boundary, diskReflinked)
	if err != nil {
		return fail(err)
	}

	row, err := dbgen.New(s.database).GetSnapshot(ctx, plan.snapID)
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

func (s *Service) finalizeCapturePublication(
	ctx context.Context,
	plan capturePlan,
	boundary *storage.CaptureBoundary,
	diskReflinked bool,
) (SnapshotManifest, error) {
	manifest, manifestBytes, memoryReflinked, err := s.sealCapturePublication(plan, boundary)
	if err != nil {
		return SnapshotManifest{}, err
	}
	if err := s.publishAndRecordCapture(ctx, plan, boundary, manifestBytes); err != nil {
		return SnapshotManifest{}, err
	}

	// Best-effort removal of raw capture directory once snapshot is published.
	// Remove rawDir before FIEMAP inspection so temporary raw CH artifacts do
	// not inflate FIEMAP_EXTENT_SHARED counts on the published snapshot.
	_ = storage.SafeRemoveTree(ctx, filepath.Join(s.stateDir, "vms"), plan.rawDir)

	logCaptureStorageStats(captureStorageReport{
		snapshotID:      plan.snapID,
		vmID:            plan.params.VM.ID,
		snapDir:         plan.snapDir,
		diskReflinked:   diskReflinked,
		memoryReflinked: memoryReflinked,
	})
	return manifest, nil
}

func (s *Service) reserveCaptureSnapshot(ctx context.Context, plan capturePlan) error {
	params := plan.params
	return store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if params.CheckQuota {
			if err := tenant.CheckBudget(ctx, tx, params.TenantID, tenant.Usage{
				StorageMiB: plan.storageMiB,
			}); err != nil {
				return err
			}
		}
		if err := s.checkHostBudgetInTx(ctx, tx, HostBound{
			Bytes: plan.estHostBytes,
		}); err != nil {
			return err
		}
		if err := store.RequireOne(dbgen.New(tx).InsertSnapshot(ctx, dbgen.InsertSnapshotParams{
			ID:              plan.snapID,
			TenantID:        params.TenantID,
			SourceSandboxID: params.SourceSandboxID,
			State:           "capturing",
			Published:       plan.publishedInt,
			Directory:       plan.snapDir,
			RawDir:          plan.rawDir,
			Manifest:        nil,
			StorageMib:      plan.storageMiB,
			HostBytes:       plan.estHostBytes,
			ExpiresAt:       plan.expiresAt,
			CreatedAt:       plan.now.Format(time.RFC3339Nano),
		})); err != nil {
			return err
		}
		params.Guard.MarkMutated()
		return nil
	})
}

func (s *Service) cleanupFailedCapture(plan capturePlan) {
	bg := context.Background()
	if markErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).MarkSnapshotDeleting(bg, plan.snapID)
		return err
	}); markErr != nil {
		slog.Warn("silo failed to mark aborted capture snapshot deleting", "snapshot", plan.snapID, errs.LogAttr(markErr))
		return
	}
	errRaw := storage.SafeRemoveTree(bg, filepath.Join(s.stateDir, "vms"), plan.rawDir)
	errFinal := storage.SafeRemoveTree(bg, filepath.Join(s.stateDir, "snapshots"), plan.snapDir)
	if errRaw == nil && errFinal == nil {
		if delErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).DeleteSnapshot(bg, plan.snapID)
			return err
		}); delErr != nil {
			slog.Warn("silo failed to delete aborted capture snapshot row", "snapshot", plan.snapID, errs.LogAttr(delErr))
		}
	} else if cleanErr := errs.Join("sandbox.capture.cleanup", []error{errRaw, errFinal}, slog.String("snapshot", plan.snapID)); cleanErr != nil {
		slog.Warn("silo deferred aborted capture snapshot cleanup", "snapshot", plan.snapID, errs.LogAttr(cleanErr))
	}
}

func (s *Service) prepareCaptureBoundary(resource hosttypes.Resource, opID string) (*storage.CaptureBoundary, error) {
	if err := os.MkdirAll(filepath.Join(resource.Dir, "capture"), 0o711); err != nil {
		return nil, err
	}
	boundary, err := storage.PrepareCapture(resource, opID)
	if err != nil {
		return nil, err
	}
	captureLeaf := filepath.Join(boundary.Path, "ch")
	type captureWriterPreparer interface {
		PrepareCaptureWriter(resource hosttypes.Resource, dst string) error
	}
	if preparer, ok := s.backend.(captureWriterPreparer); ok {
		if err := preparer.PrepareCaptureWriter(resource, captureLeaf); err != nil {
			return nil, err
		}
	}
	return boundary, nil
}

func (s *Service) capturePausedArtifacts(
	ctx context.Context,
	resource hosttypes.Resource,
	boundary *storage.CaptureBoundary,
) (bool, error) {
	if err := s.fault("capture.vm"); err != nil {
		return false, err
	}
	captureLeaf := filepath.Join(boundary.Path, "ch")
	if err := s.backend.Capture(ctx, resource, captureLeaf); err != nil {
		return false, err
	}
	diskDest := filepath.Join(boundary.Path, "publication", "disk.raw")
	return fsutil.CopyFileReflink(resource.Disk, diskDest, 0o600)
}

func (s *Service) sealCapturePublication(
	plan capturePlan,
	boundary *storage.CaptureBoundary,
) (SnapshotManifest, []byte, bool, error) {
	vm := plan.params.VM
	matReport, err := boundary.MaterializeWithReport(vm.Shape.MemoryMiB)
	if err != nil {
		return SnapshotManifest{}, nil, false, err
	}
	pubDir := filepath.Join(boundary.Path, "publication")
	if err := storage.ValidateCOWTopology(filepath.Join(pubDir, "ch"), uint64(vm.Shape.MemoryMiB)<<20); err != nil {
		return SnapshotManifest{}, nil, false, errs.Mark(err, ErrIncompatible, "sandbox.capture.validate_cow", slog.String("snapshot", plan.snapID))
	}
	var files map[string]string
	if !plan.params.SkipContentHash {
		files, err = storage.HashSnapshotTree(pubDir)
		if err != nil {
			return SnapshotManifest{}, nil, false, err
		}
		if !storage.CompleteCaptureFiles(files) {
			return SnapshotManifest{}, nil, false, errs.Fail(ErrIncompatible, "sandbox.capture.incomplete_artifacts", slog.String("snapshot", plan.snapID))
		}
	}
	if err := storage.SealTree(pubDir); err != nil {
		return SnapshotManifest{}, nil, false, fmt.Errorf("seal snapshot payloads %s: %w", plan.snapID, err)
	}
	fileStats, err := storage.StatCaptureFiles(pubDir)
	if err != nil {
		return SnapshotManifest{}, nil, false, fmt.Errorf("stat snapshot payloads %s: %w", plan.snapID, err)
	}
	if !storage.CompleteCaptureFileStats(fileStats) {
		return SnapshotManifest{}, nil, false, errs.Fail(ErrIncompatible, "sandbox.capture.incomplete_artifacts", slog.String("snapshot", plan.snapID))
	}

	manifest := SnapshotManifest{
		Format:        1,
		ID:            plan.snapID,
		TenantID:      plan.params.TenantID,
		Image:         vm.ImageDigest,
		Shape:         vm.Shape,
		Compatibility: s.backend.Compatibility(),
		Directory:     boundary.SnapshotDirIdentity,
		Files:         files,
		FileStats:     fileStats,
		CreatedAt:     plan.now,
	}
	manifestBytes := store.MarshalDoc(manifest)
	if err := boundary.SealPublication(pubDir, manifestBytes); err != nil {
		return SnapshotManifest{}, nil, false, fmt.Errorf("seal snapshot %s: %w", plan.snapID, err)
	}
	return manifest, manifestBytes, matReport.MemoryReflinked(), nil
}

func (s *Service) publishAndRecordCapture(
	ctx context.Context,
	plan capturePlan,
	boundary *storage.CaptureBoundary,
	manifestBytes []byte,
) error {
	if err := os.MkdirAll(filepath.Join(s.stateDir, "snapshots"), 0o700); err != nil {
		return fmt.Errorf("ensure snapshots dir: %w", err)
	}
	if err := boundary.Publish(plan.snapDir); err != nil {
		return fmt.Errorf("publish snapshot %s: %w", plan.snapID, err)
	}
	actualBytes := snapshotDirBytes(plan.snapDir)
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).MarkSnapshotReady(ctx, dbgen.MarkSnapshotReadyParams{
			Published: plan.publishedInt,
			Manifest:  manifestBytes,
			HostBytes: actualBytes,
			ID:        plan.snapID,
		}))
	})
}

type snapshotCleanupCheck int

const (
	snapshotCleanupSkip snapshotCleanupCheck = iota
	snapshotCleanupProceed
	snapshotCleanupGone
)

// cleanupSnapshot removes an unreferenced deleting snapshot from disk and
// SQLite. It refuses disk removal unless the durable row is already marked
// state='deleting' and unreferenced by in-process clone pins or non-terminated
// sandboxes. Running VMs retain their own POSIX hardlink to memory-ranges and
// stay independent.
func (s *Service) cleanupSnapshot(ctx context.Context, snap dbgen.Snapshot) (bool, error) {
	if s.pins.Pinned(snap.ID) {
		return false, nil
	}
	check, err := store.WithReadTx(ctx, s.database, func(tx *sql.Tx) (snapshotCleanupCheck, error) {
		q := dbgen.New(tx)
		row, err := q.GetSnapshot(ctx, snap.ID)
		if errors.Is(err, sql.ErrNoRows) {
			return snapshotCleanupGone, nil
		}
		if err != nil {
			return snapshotCleanupSkip, err
		}
		if row.State != "deleting" {
			return snapshotCleanupSkip, nil
		}
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snap.ID)
		if err != nil {
			return snapshotCleanupSkip, err
		}
		if sbCount > 0 {
			return snapshotCleanupSkip, nil
		}
		return snapshotCleanupProceed, nil
	})
	if err != nil {
		return false, err
	}
	switch check {
	case snapshotCleanupGone:
		return true, nil
	case snapshotCleanupSkip:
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
