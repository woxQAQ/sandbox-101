package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

type captureSource struct {
	parent   types.Sandbox
	receipt  runtime.InstanceReceipt
	snapshot types.Snapshot
	gate     *AdmissionGate
}

func (s *Service) captureSource(ctx context.Context, namespace, id, target string) (captureSource, error) {
	var box store.SandboxRecord
	var inst store.InstanceRecord
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		box, err = r.GetSandbox(namespace, id)
		if err != nil {
			return err
		}
		if box.Sandbox.State != types.SandboxStateRunning || box.PendingOp != store.PendingOpNone {
			return types.NewError(types.ErrCodeConflict, "capture.parent", "", nil)
		}
		inst, err = r.GetLiveInstanceForSandbox(id)
		return err
	})
	if err != nil {
		return captureSource{}, err
	}
	var receipt runtime.InstanceReceipt
	if err := json.Unmarshal(inst.Receipt, &receipt); err != nil {
		return captureSource{}, err
	}
	if err := receipt.Validate(); err != nil {
		return captureSource{}, err
	}
	if inst.State != store.InstanceStateActive || receipt.InstanceID != inst.ID || receipt.CgroupPath != inst.CgroupPath || receipt.BootID != inst.BootID {
		return captureSource{}, types.NewError(types.ErrCodeUnavailable, "capture.receipt", "", nil)
	}
	gate := s.gates.GetOrCreate(id)
	if active, open := gate.InstanceID(); !open || active != inst.ID {
		return captureSource{}, types.NewError(types.ErrCodeUnavailable, "capture.gate", "", nil)
	}
	shape := box.Sandbox.Shape
	snap := types.Snapshot{
		ID:                target,
		Namespace:         namespace,
		State:             types.SnapshotStateCapturing,
		SourceSandboxID:   id,
		ImageDigest:       box.BaseImageDigest,
		Shape:             shape,
		CompatFingerprint: receipt.CompatFingerprint,
		SizeBytes:         (uint64(shape.MemoryMiB) + uint64(shape.DiskMiB)) << 20,
		CreatedAt:         s.cfg.Clock(),
	}
	return captureSource{
		parent:   box.Sandbox,
		receipt:  receipt,
		snapshot: snap,
		gate:     gate,
	}, nil
}

func (s *Service) capture(ctx context.Context, namespace, id string, e *IdempotencyExecution) (json.RawMessage, error) {
	src, err := s.captureSource(ctx, namespace, id, e.TargetID())
	if err != nil {
		return nil, err
	}
	snap := src.snapshot
	res, err := s.AcquireCapacityWithPreemption(ctx, types.Capacity{
		DiskBytes: snap.SizeBytes,
	})
	if err != nil {
		return nil, err
	}
	defer s.ledger.Release(res)
	stage, err := s.cfg.Storage.Layout().NewStagingDir("capture-")
	if err != nil {
		return nil, err
	}
	if err := s.beginCapture(ctx, src, e, res); err != nil {
		return nil, errors.Join(err, os.RemoveAll(stage))
	}
	art, err := s.freezeAndSeal(ctx, src, stage)
	err = errors.Join(err, os.RemoveAll(stage))
	var response json.RawMessage
	if err == nil {
		response, err = s.finishCapture(ctx, snap, art, e)
	}
	if err != nil {
		return nil, errors.Join(err, s.abortCapture(ctx, snap))
	}
	return response, nil
}

// The capturing row carries the durable reservation. Capture does not mutate
// the parent's revision, pending operation, lease, or last update timestamp.
func (s *Service) beginCapture(ctx context.Context, src captureSource, e *IdempotencyExecution, res *Reservation) error {
	return s.ledger.write(ctx, s.db, res, func(tx store.Tx) error {
		p := src.parent
		rec, err := tx.GetSandbox(p.Namespace, p.ID)
		if err != nil {
			return err
		}
		if rec.Sandbox.State != types.SandboxStateRunning || rec.PendingOp != store.PendingOpNone || rec.Sandbox.Revision != p.Revision {
			return types.NewError(types.ErrCodeConflict, "capture.parent", "", nil)
		}
		inst, err := tx.GetLiveInstanceForSandbox(p.ID)
		if err != nil {
			return err
		}
		if inst.ID != src.receipt.InstanceID || inst.State != store.InstanceStateActive {
			return types.NewError(types.ErrCodeConflict, "capture.instance", "", nil)
		}
		if err := tx.CreateSnapshot(store.SnapshotRecord{
			Snapshot:  src.snapshot,
			UpdatedAt: src.snapshot.CreatedAt,
		}); err != nil {
			return err
		}
		return e.CrossedEffectTx(tx, src.snapshot.CreatedAt)
	})
}

func (s *Service) freezeAndSeal(ctx context.Context, src captureSource, stage string) (art storage.SnapshotArtifact, err error) {
	err = s.withFrozenParent(ctx, src, func() error {
		art, err = s.sealFrozen(ctx, src, stage)
		return err
	})
	return art, err
}

func (s *Service) withFrozenParent(ctx context.Context, src captureSource, save func() error) (err error) {
	resumeAdmissions := src.gate.HoldNewAdmissions()
	defer resumeAdmissions()
	// Lost RPC replies leave the guest's actual freeze/pause state uncertain.
	// Recovery must run even after caller cancellation, before admission resumes.
	attemptedPause := false
	defer func() {
		if recovery := s.recoverParent(ctx, src, attemptedPause); recovery != nil {
			err = errors.Join(err, recovery)
		}
	}()
	attemptedPause, err = s.freezeGuest(ctx, src.receipt)
	if err != nil {
		return err
	}
	return save()
}

func (s *Service) freezeGuest(ctx context.Context, r runtime.InstanceReceipt) (attemptedPause bool, err error) {
	if _, err := s.cfg.Runtime.QuiesceGuest(ctx, r, true); err != nil {
		return false, err
	}
	return true, s.cfg.Runtime.PauseVM(ctx, r)
}

func (s *Service) sealFrozen(ctx context.Context, src captureSource, stage string) (storage.SnapshotArtifact, error) {
	var art storage.SnapshotArtifact
	disk, err := s.cfg.Storage.Layout().InstanceWritablePath(src.receipt.InstanceID)
	if err != nil {
		return art, err
	}
	files, err := s.cfg.Runtime.SaveState(ctx, src.receipt, stage)
	if err != nil {
		return art, err
	}
	snap := src.snapshot
	return s.cfg.Storage.SealSnapshot(ctx, storage.SealSnapshotRequest{
		SnapshotID:            snap.ID,
		ImageDigest:           snap.ImageDigest,
		Shape:                 snap.Shape,
		StagingDir:            stage,
		ConfigFile:            files.ConfigPath,
		MemoryFile:            files.MemoryPath,
		StateFile:             files.StatePath,
		SourceWritablePath:    disk,
		HostCompatFingerprint: snap.CompatFingerprint,
	})
}

func (s *Service) recoverParent(ctx context.Context, src captureSource, attemptedPause bool) error {
	base := context.WithoutCancel(ctx)
	var resumeErr error
	if attemptedPause {
		resume, cancel := context.WithTimeout(base, 30*time.Second)
		resumeErr = s.cfg.Runtime.ResumeVM(resume, src.receipt)
		cancel()
	}
	thaw, cancel := context.WithTimeout(base, 30*time.Second)
	_, thawErr := s.cfg.Runtime.UnquiesceGuest(thaw, src.receipt)
	cancel()
	if resumeErr == nil && thawErr == nil {
		return nil
	}
	err := s.failRunning(ctx, src.parent, src.receipt.InstanceID, "capture recovery failed")
	return errors.Join(resumeErr, thawErr, err)
}

func (s *Service) finishCapture(ctx context.Context, snap types.Snapshot, art storage.SnapshotArtifact, e *IdempotencyExecution) (json.RawMessage, error) {
	ready := snap
	ready.SizeBytes = art.SizeBytes
	ready.State = types.SnapshotStateReady
	response, err := json.Marshal(ready)
	if err != nil {
		return nil, err
	}
	err = s.commitSnapshot(ctx, snap, art, func(tx store.Tx, now time.Time) error {
		return e.CompleteTx(tx, response, now)
	})
	return response, err
}

// Both online and sleep snapshots replace the durable estimate with actual
// bytes in the transaction publishing the snapshot and its operation result.
func (s *Service) commitSnapshot(ctx context.Context, snap types.Snapshot, art storage.SnapshotArtifact, commit func(store.Tx, time.Time) error) error {
	if art.SnapshotID != snap.ID || art.CompatFingerprint != snap.CompatFingerprint {
		return types.NewError(types.ErrCodeIncompatible, "capture.seal", "", nil)
	}
	var extra uint64
	if art.SizeBytes > snap.SizeBytes {
		extra = art.SizeBytes - snap.SizeBytes
	}
	res, err := s.AcquireCapacityWithPreemption(ctx, types.Capacity{
		DiskBytes: extra,
	})
	if err != nil {
		return err
	}
	defer s.ledger.Release(res)
	meta, err := json.Marshal(art.Meta)
	if err != nil {
		return err
	}
	update := store.SnapshotReadyUpdate{
		ID:                snap.ID,
		CompatFingerprint: snap.CompatFingerprint,
		StorageMeta:       meta,
		SizeBytes:         art.SizeBytes,
		UpdatedAt:         s.cfg.Clock(),
	}
	return s.ledger.write(ctx, s.db, res, func(tx store.Tx) error {
		if err := tx.MarkSnapshotReady(update); err != nil {
			return err
		}
		return commit(tx, update.UpdatedAt)
	})
}
