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
	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/tenant"
)

type captureParams struct {
	VM              VMRecord
	TenantID        string
	PoolKey         string
	Adopt           func(*sql.Tx, dbgen.Snapshot) error
	SkipContentHash bool
	ExpiredPause    bool
	FreezeOpID      string
	ResumeAfter     bool
	Guard           *idemGuard
}

func (p captureParams) effectiveFreezeOpID(planOpID string) string {
	if p.FreezeOpID != "" {
		return p.FreezeOpID
	}
	return planOpID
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
	row          dbgen.Snapshot
}

func (s *Service) newCapturePlan(params captureParams) capturePlan {
	vm := params.VM
	snapID := snapshot.NewID()
	opID := newID("op-")
	storageMiB := snapshotStorageMiB(vm.Shape)
	now := time.Now().UTC()
	return capturePlan{
		params:       params,
		snapID:       snapID,
		opID:         opID,
		snapDir:      s.snapshots.Dir(snapID),
		rawDir:       filepath.Join(vm.Directory, "capture", opID),
		storageMiB:   storageMiB,
		estHostBytes: (storageMiB << 20) + (64 << 20),
		now:          now,
	}
}

// Capture commits the first durable reference with the ready transition.
// A running fork instead holds the pin until its last branch finishes.
func validateCaptureParams(params captureParams) error {
	if params.PoolKey != "" {
		if params.TenantID != "" || params.Adopt != nil || params.SkipContentHash || params.PoolKey != bootCacheKey(params.VM.ImageDigest, params.VM.Shape) {
			return errs.InvalidInput("sandbox.capture", "invalid boot cache capture")
		}
	} else if params.TenantID == "" || params.TenantID != params.VM.TenantID || (params.Adopt == nil) != params.SkipContentHash {
		return errs.InvalidInput("sandbox.capture", "invalid tenant capture")
	}
	return nil
}

const captureRecoveryTimeout = 10 * time.Second

func (s *Service) detachedRecoveryContext(parent context.Context) (context.Context, context.CancelFunc) {
	timeout := captureRecoveryTimeout
	if s.recoveryTimeout > 0 {
		timeout = s.recoveryTimeout
	}
	return context.WithTimeout(context.WithoutCancel(parent), timeout)
}

func shouldFenceCaptureFailure(params captureParams) bool {
	if params.VM.SandboxID == "" {
		return false
	}
	return !params.ExpiredPause
}

func (s *Service) captureVM(ctx context.Context, params captureParams) (result captureResult, err error) {
	if err := validateCaptureParams(params); err != nil {
		return captureResult{}, err
	}
	if s.guest == nil {
		return captureResult{}, errs.Fail(ErrIncompatible, "sandbox.capture.guest_unavailable")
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
		releasePin()
		s.cleanupFailedCapture(plan)
		return captureResult{}, cause
	}

	resource := params.VM.Resource(s.dataDir)
	boundary, err := s.prepareCaptureBoundary(resource, plan.opID)
	if err != nil {
		return fail(err)
	}
	freeze, err := s.freezeForCapture(ctx, params, resource, params.effectiveFreezeOpID(plan.opID))
	if err != nil {
		return fail(err)
	}

	state := &captureRunState{
		resource:     resource,
		freezeOpID:   freeze.OpID,
		freezeGen:    freeze.FreezeGen,
		freezeHeld:   true,
		expiredPause: params.ExpiredPause,
	}
	defer func() {
		if state.needsRecovery(params.ResumeAfter, err) {
			_ = s.recoverAndFenceCapture(ctx, params, state)
		}
	}()

	if err = s.fault("capture.pause"); err != nil {
		return fail(err)
	}
	state.pauseAttempted = true
	if err = s.backend.Pause(ctx, resource); err != nil {
		return fail(err)
	}
	state.pauseConfirmed = true

	diskReflinked, err := s.capturePausedArtifacts(ctx, resource, boundary)
	if err != nil {
		return fail(err)
	}
	if params.ResumeAfter {
		if resumeErr := s.recoverAndFenceCapture(ctx, params, state); resumeErr != nil {
			return fail(resumeErr)
		}
	}

	manifest, err := s.finalizeCapturePublication(ctx, &plan, boundary, diskReflinked)
	if err != nil {
		return fail(err)
	}

	transferPin = true
	return captureResult{
		Snapshot:   plan.row,
		Manifest:   manifest,
		ReleasePin: releasePin,
	}, nil
}

func (s *Service) recoverAndFenceCapture(ctx context.Context, params captureParams, state *captureRunState) error {
	state.recoveryAttempted = true
	recCtx, recCancel := s.detachedRecoveryContext(ctx)
	defer recCancel()
	recErr := s.recoverCaptureState(recCtx, state)
	if recErr != nil && shouldFenceCaptureFailure(params) {
		s.fenceSandbox(ctx, params.VM.SandboxID, FenceReasonUncertainCapture)
	}
	return recErr
}

type captureRunState struct {
	resource          host.Resource
	freezeOpID        string
	freezeGen         uint64
	freezeHeld        bool
	expiredPause      bool
	pauseAttempted    bool
	pauseConfirmed    bool
	recoveryAttempted bool
}

func (st *captureRunState) needsRecovery(resumeAfter bool, err error) bool {
	if st.recoveryAttempted {
		return false
	}
	if st.expiredPause {
		return err != nil && st.pauseAttempted
	}
	return (st.pauseAttempted || st.freezeHeld) && (resumeAfter || err != nil)
}

func confirmGuestFreeze(vmID, opID string, frozen host.GuestFreeze) (host.GuestFreeze, error) {
	if !frozen.Frozen || frozen.FreezeGen == 0 {
		return host.GuestFreeze{}, errs.Fail(ErrIncompatible, "sandbox.capture.freeze_unconfirmed", slog.String("vm", vmID))
	}
	if frozen.OpID == "" {
		frozen.OpID = opID
	}
	return frozen, nil
}

func (s *Service) freezeForCapture(
	ctx context.Context,
	params captureParams,
	resource host.Resource,
	opID string,
) (host.GuestFreeze, error) {
	if err := s.fault("capture.freeze"); err != nil {
		return host.GuestFreeze{}, err
	}
	if params.ExpiredPause {
		if err := s.backend.SetNetworkEnabled(ctx, resource, false); err != nil {
			return host.GuestFreeze{}, err
		}
		if obs, inspectErr := s.backend.Inspect(ctx, resource); inspectErr == nil && obs.Alive && obs.Paused {
			if err := s.backend.Unpause(ctx, resource); err != nil {
				return host.GuestFreeze{}, err
			}
		}
	}
	frozen, err := s.guest.Freeze(ctx, resource, opID)
	if err == nil {
		return confirmGuestFreeze(params.VM.ID, opID, frozen)
	}
	if params.ExpiredPause && errors.Is(err, host.ErrConflict) && frozen.State == "running" && !frozen.Frozen {
		return s.retryRetiredExpiredFreeze(ctx, params, resource)
	}
	if !params.ExpiredPause {
		s.recoverFailedFreeze(ctx, params, resource, opID, err)
	}
	return host.GuestFreeze{}, err
}

func (s *Service) retryRetiredExpiredFreeze(
	ctx context.Context,
	params captureParams,
	resource host.Resource,
) (host.GuestFreeze, error) {
	nextOpID, err := s.persistPauseOpID(ctx, params.VM.SandboxID, newID("op-"), true)
	if err != nil {
		return host.GuestFreeze{}, err
	}
	frozen, err := s.guest.Freeze(ctx, resource, nextOpID)
	if err != nil {
		return host.GuestFreeze{}, err
	}
	return confirmGuestFreeze(params.VM.ID, nextOpID, frozen)
}

func (s *Service) recoverFailedFreeze(
	ctx context.Context,
	params captureParams,
	resource host.Resource,
	opID string,
	freezeErr error,
) {
	uncertain := errs.IsUncertain(freezeErr) || ctx.Err() != nil
	recCtx, recCancel := s.detachedRecoveryContext(ctx)
	defer recCancel()
	_, abortErr := s.guest.Thaw(recCtx, resource, host.GuestThawRequest{
		Mode: host.GuestThawAbort,
		OpID: opID,
	})
	if uncertain && abortErr != nil && shouldFenceCaptureFailure(params) {
		s.fenceSandbox(ctx, params.VM.SandboxID, FenceReasonUncertainCapture)
	}
}

func (s *Service) recoverCaptureState(ctx context.Context, state *captureRunState) error {
	if state.pauseAttempted {
		needUnpause := state.pauseConfirmed
		if !needUnpause {
			obs, inspectErr := s.backend.Inspect(ctx, state.resource)
			needUnpause = inspectErr != nil || (obs.Alive && obs.Paused)
		}
		if needUnpause {
			if state.expiredPause {
				if err := s.backend.SetNetworkEnabled(ctx, state.resource, false); err != nil {
					return err
				}
			}
			if err := s.backend.Unpause(ctx, state.resource); err != nil {
				return err
			}
		}
		state.pauseAttempted = false
		state.pauseConfirmed = false
	}
	if state.freezeHeld && !state.expiredPause {
		req := host.GuestThawRequest{
			Mode:      host.GuestThawOwned,
			OpID:      state.freezeOpID,
			FreezeGen: state.freezeGen,
		}
		thawed, err := s.guest.Thaw(ctx, state.resource, req)
		if err != nil && errs.IsUncertain(err) && ctx.Err() == nil {
			thawed, err = s.guest.Thaw(ctx, state.resource, req)
		}
		if err != nil {
			return err
		}
		if thawed.Frozen {
			return errs.NewUncertain("sandbox.capture.thaw_still_frozen", slog.String("vm", state.resource.VMID))
		}
		state.freezeHeld = false
	}
	return nil
}

func (s *Service) finalizeCapturePublication(
	ctx context.Context,
	plan *capturePlan,
	boundary *storage.CaptureBoundary,
	diskReflinked bool,
) (SnapshotManifest, error) {
	manifest, memoryReflinked, err := s.sealCapturePublication(*plan, boundary)
	if err != nil {
		return SnapshotManifest{}, err
	}
	if err := s.publishAndRecordCapture(ctx, plan, boundary, manifest); err != nil {
		return SnapshotManifest{}, err
	}

	// Remove rawDir before FIEMAP inspection so temporary capture files
	// do not inflate FIEMAP_EXTENT_SHARED counts.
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

func (s *Service) reserveCaptureSnapshot(ctx context.Context, plan capturePlan) error {
	params := plan.params
	return store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if params.TenantID != "" {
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
			ID:             plan.snapID,
			TenantID:       params.TenantID,
			State:          "capturing",
			ImageDigest:    params.VM.ImageDigest,
			Vcpus:          int64(params.VM.Shape.VCPUs),
			MemoryMib:      params.VM.Shape.MemoryMiB,
			DiskMib:        params.VM.Shape.DiskMiB,
			RawDir:         plan.rawDir,
			ManifestSha256: "",
			StorageMib:     plan.storageMiB,
			HostBytes:      plan.estHostBytes,
			CreatedAt:      plan.now.Format(time.RFC3339Nano),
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
		_, err := dbgen.New(tx).AbortCapture(bg, plan.snapID)
		return err
	}); markErr != nil {
		slog.Warn("silo failed to mark aborted capture snapshot deleting", "snapshot", plan.snapID, errs.LogAttr(markErr))
		return
	}
	s.cleanupRetired(bg, plan.snapID)
}

func (s *Service) prepareCaptureBoundary(resource host.Resource, opID string) (*storage.CaptureBoundary, error) {
	if err := os.MkdirAll(filepath.Join(resource.Dir, "capture"), 0o711); err != nil {
		return nil, err
	}
	boundary, err := storage.PrepareCapture(resource, opID)
	if err != nil {
		return nil, err
	}
	captureLeaf := filepath.Join(boundary.Path, "ch")
	type captureWriterPreparer interface {
		PrepareCaptureWriter(resource host.Resource, dst string) error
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
	resource host.Resource,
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
	return fsx.CopyFileReflink(resource.Disk, diskDest, 0o600)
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
		ID:            plan.snapID,
		TenantID:      plan.params.TenantID,
		Image:         vm.ImageDigest,
		Shape:         vm.Shape,
		Compatibility: s.backend.Compatibility(),
		GuestFeatures: []string{snapshot.GuestFeatureWorkloadFreezer},
		Directory:     boundary.SnapshotDirIdentity,
		Files:         files,
		FileStats:     fileStats,
		CreatedAt:     plan.now,
	}
	return manifest, matReport.MemoryReflinked(), nil
}

func (s *Service) publishAndRecordCapture(
	ctx context.Context,
	plan *capturePlan,
	boundary *storage.CaptureBoundary,
	manifest SnapshotManifest,
) error {
	pubDir := filepath.Join(boundary.Path, "publication")
	manifestSHA256, actualBytes, err := s.snapshots.SealAndCommit(boundary, pubDir, manifest)
	if err != nil {
		return err
	}
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		row, err := q.MarkSnapshotReady(ctx, dbgen.MarkSnapshotReadyParams{
			ManifestSha256: manifestSHA256,
			HostBytes:      actualBytes,
			ID:             plan.snapID,
		})
		if err != nil {
			return err
		}
		if err := validateSnapshotManifest(row, manifest); err != nil {
			return err
		}
		plan.row = row
		if key := plan.params.PoolKey; key != "" {
			if !s.bootCacheWanted(key) {
				return ErrConflict
			}
			return store.RequireOne(q.InsertBootCache(ctx, dbgen.InsertBootCacheParams{
				PoolKey:    key,
				SnapshotID: plan.snapID,
			}))
		}
		if plan.params.Adopt != nil {
			return plan.params.Adopt(tx, plan.row)
		}
		return nil
	})
}

// Deleting is terminal. No new pin or durable reference can be admitted after
// the tombstone commits. A running clone holds its own link to memory-ranges.
func (s *Service) cleanupSnapshot(ctx context.Context, id string) (bool, error) {
	row, err := dbgen.New(s.database).GetSnapshotCleanup(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil || row.Eligible == 0 || s.snapshots.Pinned(id) {
		return false, err
	}
	if err := s.snapshots.Remove(ctx, id, row.RawDir); err != nil {
		return false, err
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).DeleteSnapshot(ctx, id)
		return err
	}); err != nil {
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
	memStats, memErr := fsx.InspectFileExtents(filepath.Join(report.snapDir, "ch", "memory-ranges"))
	diskStats, diskErr := fsx.InspectFileExtents(filepath.Join(report.snapDir, "disk.raw"))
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
