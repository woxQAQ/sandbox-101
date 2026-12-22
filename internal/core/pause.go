package core

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// The caller holds the sandbox lock through teardown. The idempotency target
// is the sandbox, so each sleep cycle needs its own private snapshot ID.
func (s *Service) pause(ctx context.Context, box store.SandboxRecord, e *IdempotencyExecution) (json.RawMessage, error) {
	id, err := s.cfg.IDGenerator("snap")
	if err != nil {
		return nil, err
	}
	src, err := s.captureSource(ctx, box.Sandbox.Namespace, box.Sandbox.ID, id)
	if err != nil {
		return nil, err
	}
	res, err := s.AcquireCapacityWithPreemption(ctx, types.Capacity{
		DiskBytes: src.snapshot.SizeBytes,
	})
	if err != nil {
		return nil, err
	}
	defer s.ledger.Release(res)
	stage, err := s.cfg.Storage.BeginSnapshot(ctx, src.receipt.InstanceID)
	if err != nil {
		return nil, err
	}
	inst, err := s.beginPause(ctx, src, e, res)
	if err != nil {
		return nil, errors.Join(err, stage.Close())
	}

	art, err := s.sealSleepSnapshot(ctx, src, stage)
	if err == nil {
		err = stage.Close()
	}
	var response json.RawMessage
	if err == nil {
		response, err = s.finishPause(ctx, src, art, e)
	}
	if err != nil {
		failed := s.failRunning(ctx, box.Sandbox, inst.ID, "pause failed")
		return nil, errors.Join(err, failed, s.abortSleepSnapshot(ctx, id, stage))
	}

	// Pause is committed. A blocked teardown stays charged for reconciliation.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	_ = s.TeardownReleasingInstance(cleanup, inst)
	return response, nil
}

func (s *Service) beginPause(ctx context.Context, src captureSource, e *IdempotencyExecution, res *Reservation) (store.InstanceRecord, error) {
	var inst store.InstanceRecord
	err := s.ledger.write(ctx, s.db, res, func(tx store.Tx) error {
		var err error
		inst, err = tx.GetLiveInstanceForSandbox(src.parent.ID)
		if err != nil {
			return err
		}
		if inst.ID != src.receipt.InstanceID || inst.State != store.InstanceStateActive {
			return types.NewError(types.ErrCodeConflict, "pause.instance", "", nil)
		}
		now := src.snapshot.CreatedAt
		if err := tx.CreateSnapshot(store.SnapshotRecord{
			Snapshot:          src.snapshot,
			InternalSandboxID: src.parent.ID,
			UpdatedAt:         now,
		}); err != nil {
			return err
		}
		if _, err := tx.SetSandboxPending(store.SandboxPendingUpdate{
			Namespace:        src.parent.Namespace,
			SandboxID:        src.parent.ID,
			ExpectedRevision: src.parent.Revision,
			PendingOp:        store.PendingOpPause,
			UpdatedAt:        now,
		}); err != nil {
			return err
		}
		return e.CrossedEffectTx(tx, now)
	})
	return inst, err
}

func (s *Service) sealSleepSnapshot(ctx context.Context, src captureSource, stage storage.SnapshotStage) (storage.SnapshotArtifact, error) {
	s.monitor.Unwatch(src.parent.ID, src.receipt.InstanceID)
	src.gate.CloseAndSever()
	s.autoRenew.Forget(src.parent.ID)
	if _, err := s.cfg.Egress.RevokeEgress(ctx, protocol.RevokeEgressRequest{
		InstanceID: src.receipt.InstanceID,
		SandboxID:  src.parent.ID,
	}); err != nil {
		return storage.SnapshotArtifact{}, err
	}
	if _, err := s.freezeGuest(ctx, src.receipt); err != nil {
		return storage.SnapshotArtifact{}, err
	}
	return s.sealFrozen(ctx, src, stage)
}

func (s *Service) finishPause(ctx context.Context, src captureSource, art storage.SnapshotArtifact, e *IdempotencyExecution) (json.RawMessage, error) {
	snap := src.snapshot
	var response json.RawMessage
	err := s.commitSnapshot(ctx, snap, art, func(tx store.Tx, now time.Time) error {
		if err := tx.MarkInstanceReleasing(src.receipt.InstanceID, now); err != nil {
			return err
		}
		paused, err := tx.CommitSandboxTransition(store.SandboxTransitionUpdate{
			Namespace:        src.parent.Namespace,
			SandboxID:        src.parent.ID,
			ExpectedRevision: src.parent.Revision,
			NextState:        types.SandboxStatePaused,
			SleepSnapshotID:  snap.ID,
			UpdatedAt:        now,
		})
		if err != nil {
			return err
		}
		response, err = completeSandbox(tx, e, paused, now)
		return err
	})
	return response, err
}

func (s *Service) abortSleepSnapshot(ctx context.Context, id string, stage storage.SnapshotStage) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	// Keep the capturing charge for startup cleanup if staging files remain.
	if err := stage.Close(); err != nil {
		return errors.Join(err, s.cfg.Storage.RemoveSnapshot(cleanup, id))
	}
	s.snapshots.Lock()
	defer s.snapshots.Unlock()
	now := s.cfg.Clock()
	if err := s.db.WriteTx(cleanup, func(tx store.Tx) error {
		return tx.MarkInternalSnapshotDeleting(id, now)
	}); err != nil {
		return err
	}
	return s.reclaimSnapshot(cleanup, id)
}
