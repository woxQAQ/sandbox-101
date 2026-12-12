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
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/tenant"
)

type captureParams struct {
	VM              VMRecord
	TenantID        string
	SourceSandboxID string
	PoolKey         string
	Kind            snapshot.Kind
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
	snapID := snapshot.NewID(params.Kind)
	opID := newID("op-")
	storageMiB := snapshotStorageMiB(vm.Shape)
	now := time.Now().UTC()
	publishedInt := int64(0)
	expiresAt := ""
	// Goldens are private system infrastructure: never published, never expiring.
	if params.Published && params.Kind != snapshot.KindGolden {
		publishedInt = 1
		expiresAt = snapshotExpiresAt(now, params.TTLSeconds)
	}
	return capturePlan{
		params:       params,
		snapID:       snapID,
		opID:         opID,
		snapDir:      s.snapshots.Dir(snapID),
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
// <dataDir>/{snapshots,goldens}/<snapID>, and commits its ready DB record.
//
// The returned snapshot stays pinned in s.snapshots until the caller invokes
// result.ReleasePin, preventing background GC from collecting an unpublished
// snapshot before Pause or Fork finishes adopting it.
// validateCaptureParams enforces the kind-specific ownership contract of a
// snapshots row. Capture is the only insert path, so the check lives here
// rather than in the schema.
func validateCaptureParams(params captureParams) error {
	if !params.Kind.Valid() {
		return errs.InvalidInput("sandbox.capture", "capture requires a golden, template, or checkpoint kind")
	}
	switch params.Kind {
	case snapshot.KindGolden:
		if params.TenantID != "" || params.SourceSandboxID != "" || params.PoolKey == "" {
			return errs.InvalidInput("sandbox.capture", "golden capture requires a pool key and no tenant or source sandbox")
		}
		if params.Published || params.TTLSeconds != 0 {
			return errs.InvalidInput("sandbox.capture", "golden capture is never published and never expires")
		}
	case snapshot.KindTemplate:
		if params.TenantID == "" || params.SourceSandboxID != "" || params.PoolKey != "" {
			return errs.InvalidInput("sandbox.capture", "template capture requires a tenant and no source sandbox or pool key")
		}
	case snapshot.KindCheckpoint:
		if params.TenantID == "" || params.SourceSandboxID == "" || params.PoolKey != "" {
			return errs.InvalidInput("sandbox.capture", "checkpoint capture requires a tenant and a source sandbox")
		}
	}
	return nil
}

func (s *Service) captureVM(ctx context.Context, params captureParams) (result captureResult, err error) {
	if err := validateCaptureParams(params); err != nil {
		return captureResult{}, err
	}
	plan := s.newCapturePlan(params)
	releasePin := s.snapshots.Pin(plan.snapID)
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

	resource := params.VM.Resource(s.dataDir)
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
	manifest, memoryReflinked, err := s.sealCapturePublication(plan, boundary)
	if err != nil {
		return SnapshotManifest{}, err
	}
	if err := s.publishAndRecordCapture(ctx, plan, boundary, manifest); err != nil {
		return SnapshotManifest{}, err
	}

	// Best-effort removal of raw capture directory once snapshot is published.
	// Remove rawDir before FIEMAP inspection so temporary raw CH artifacts do
	// not inflate FIEMAP_EXTENT_SHARED counts on the published snapshot.
	_ = storage.SafeRemoveTree(ctx, filepath.Join(s.dataDir, "vms"), plan.rawDir)

	logCaptureStorageStats(captureStorageReport{
		snapshotID:      plan.snapID,
		vmID:            plan.params.VM.ID,
		snapDir:         plan.snapDir,
		diskReflinked:   diskReflinked,
		memoryReflinked: memoryReflinked,
	})
	return manifest, nil
}

// captureKindName resolves the durable snapshots.kind label of a capture plan.
func captureKindName(plan capturePlan) string {
	kind := plan.params.Kind
	if kind == "" {
		kind = snapshot.KindTemplate
	}
	return snapshot.KindName(kind)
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
			Kind:            captureKindName(plan),
			TenantID:        params.TenantID,
			SourceSandboxID: params.SourceSandboxID,
			PoolKey:         params.PoolKey,
			State:           "capturing",
			Published:       plan.publishedInt,
			RawDir:          plan.rawDir,
			ManifestSha256:  "",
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
	if removeErr := s.snapshots.Remove(bg, plan.snapID, plan.rawDir); removeErr == nil {
		if delErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).DeleteSnapshot(bg, plan.snapID)
			return err
		}); delErr != nil {
			slog.Warn("silo failed to delete aborted capture snapshot row", "snapshot", plan.snapID, errs.LogAttr(delErr))
		}
	} else {
		slog.Warn("silo deferred aborted capture snapshot cleanup", "snapshot", plan.snapID, errs.LogAttr(removeErr))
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
) (SnapshotManifest, bool, error) {
	vm := plan.params.VM
	matReport, err := boundary.MaterializeWithReport(vm.Shape.MemoryMiB)
	if err != nil {
		return SnapshotManifest{}, false, err
	}
	pubDir := filepath.Join(boundary.Path, "publication")
	if err := storage.ValidateCOWTopology(filepath.Join(pubDir, "ch"), uint64(vm.Shape.MemoryMiB)<<20); err != nil {
		return SnapshotManifest{}, false, errs.Mark(err, ErrIncompatible, "sandbox.capture.validate_cow", slog.String("snapshot", plan.snapID))
	}
	var files map[string]string
	if !plan.params.SkipContentHash {
		files, err = storage.HashSnapshotTree(pubDir)
		if err != nil {
			return SnapshotManifest{}, false, err
		}
		if !storage.CompleteCaptureFiles(files) {
			return SnapshotManifest{}, false, errs.Fail(ErrIncompatible, "sandbox.capture.incomplete_artifacts", slog.String("snapshot", plan.snapID))
		}
	}
	if err := storage.SealTree(pubDir); err != nil {
		return SnapshotManifest{}, false, fmt.Errorf("seal snapshot payloads %s: %w", plan.snapID, err)
	}
	fileStats, err := storage.StatCaptureFiles(pubDir)
	if err != nil {
		return SnapshotManifest{}, false, fmt.Errorf("stat snapshot payloads %s: %w", plan.snapID, err)
	}
	if !storage.CompleteCaptureFileStats(fileStats) {
		return SnapshotManifest{}, false, errs.Fail(ErrIncompatible, "sandbox.capture.incomplete_artifacts", slog.String("snapshot", plan.snapID))
	}

	manifest := SnapshotManifest{
		Format:        1,
		ID:            plan.snapID,
		Kind:          captureKindName(plan),
		TenantID:      plan.params.TenantID,
		Image:         vm.ImageDigest,
		Shape:         vm.Shape,
		Compatibility: s.backend.Compatibility(),
		Directory:     boundary.SnapshotDirIdentity,
		Files:         files,
		FileStats:     fileStats,
		CreatedAt:     plan.now,
	}
	return manifest, matReport.MemoryReflinked(), nil
}

func (s *Service) publishAndRecordCapture(
	ctx context.Context,
	plan capturePlan,
	boundary *storage.CaptureBoundary,
	manifest SnapshotManifest,
) error {
	pubDir := filepath.Join(boundary.Path, "publication")
	manifestSHA256, actualBytes, err := s.snapshots.SealAndPublish(boundary, pubDir, manifest)
	if err != nil {
		return err
	}
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).MarkSnapshotReady(ctx, dbgen.MarkSnapshotReadyParams{
			Published:      plan.publishedInt,
			ManifestSha256: manifestSHA256,
			HostBytes:      actualBytes,
			ID:             plan.snapID,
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
	if s.snapshots.Pinned(snap.ID) {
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
	if err := s.snapshots.Remove(ctx, snap.ID, snap.RawDir); err != nil {
		return false, err
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snap.ID)
		if err != nil {
			return err
		}
		if sbCount > 0 || s.snapshots.Pinned(snap.ID) {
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
