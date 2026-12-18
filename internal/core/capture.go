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
	"github.com/woxQAQ/silo/protocol"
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
	res, err := s.ledger.Reserve(types.Capacity{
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
	disk, err := s.cfg.Storage.Layout().InstanceWritablePath(src.receipt.InstanceID)
	if err != nil {
		return art, err
	}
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
	if _, err := s.cfg.Runtime.QuiesceGuest(ctx, src.receipt, true); err != nil {
		return art, err
	}
	attemptedPause = true
	if err := s.cfg.Runtime.PauseVM(ctx, src.receipt); err != nil {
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
	src.gate.CloseAndSever()
	revoke, cancel := context.WithTimeout(base, 10*time.Second)
	_, revokeErr := s.cfg.Egress.RevokeEgress(revoke, protocol.RevokeEgressRequest{
		InstanceID: src.receipt.InstanceID,
		SandboxID:  src.parent.ID,
	})
	cancel()
	now := s.cfg.Clock()
	failed, cancel := context.WithTimeout(base, 15*time.Second)
	defer cancel()
	err := s.ledger.write(failed, s.db, nil, func(tx store.Tx) error {
		if err := tx.MarkInstanceReleasing(src.receipt.InstanceID, now); err != nil {
			return err
		}
		_, err := tx.CommitSandboxTransition(store.SandboxTransitionUpdate{
			Namespace:        src.parent.Namespace,
			SandboxID:        src.parent.ID,
			ExpectedRevision: src.parent.Revision,
			NextState:        types.SandboxStateFailed,
			FailureReason:    "capture recovery failed",
			UpdatedAt:        now,
		})
		return err
	})
	if revokeErr != nil && err == nil {
		// If the proxy cannot confirm revocation, immediately remove the VM's
		// transport as well. A blocked release remains charged for reconciliation.
		err = s.TeardownReleasingInstance(failed, store.InstanceRecord{
			ID: src.receipt.InstanceID,
		})
	}
	return errors.Join(resumeErr, thawErr, revokeErr, err)
}

func (s *Service) finishCapture(ctx context.Context, snap types.Snapshot, art storage.SnapshotArtifact, e *IdempotencyExecution) (json.RawMessage, error) {
	if art.SnapshotID != snap.ID || art.CompatFingerprint != snap.CompatFingerprint {
		return nil, types.NewError(types.ErrCodeIncompatible, "capture.seal", "", nil)
	}
	var extra uint64
	if art.SizeBytes > snap.SizeBytes {
		extra = art.SizeBytes - snap.SizeBytes
	}
	res, err := s.ledger.Reserve(types.Capacity{
		DiskBytes: extra,
	})
	if err != nil {
		return nil, err
	}
	defer s.ledger.Release(res)
	snap.SizeBytes = art.SizeBytes
	snap.State = types.SnapshotStateReady
	response, err := json.Marshal(snap)
	if err != nil {
		return nil, err
	}
	meta, err := json.Marshal(art.Meta)
	if err != nil {
		return nil, err
	}
	update := store.SnapshotReadyUpdate{
		ID:                snap.ID,
		CompatFingerprint: snap.CompatFingerprint,
		StorageMeta:       meta,
		SizeBytes:         snap.SizeBytes,
		UpdatedAt:         s.cfg.Clock(),
	}
	err = s.ledger.write(ctx, s.db, res, func(tx store.Tx) error {
		if err := tx.MarkSnapshotReady(update); err != nil {
			return err
		}
		return e.CompleteTx(tx, response, update.UpdatedAt)
	})
	return response, err
}
