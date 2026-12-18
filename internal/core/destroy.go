package core

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

func (s *Service) destroy(ctx context.Context, box store.SandboxRecord, e *IdempotencyExecution) (json.RawMessage, error) {
	v := box.Sandbox
	response := json.RawMessage(`{}`)
	if v.State == types.SandboxStateDestroyed {
		s.collectSandbox(ctx, v.ID)
		return response, nil
	}
	insts, err := s.beginDestroy(ctx, box, e)
	if err != nil {
		return nil, err
	}
	for _, inst := range insts {
		s.monitor.Unwatch(v.ID, inst.ID)
	}
	s.gates.CloseAndRemove(v.ID)
	s.autoRenew.Forget(v.ID)
	// Once access is severed a disconnected client cannot cancel termination.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	var revokeErr error
	for _, inst := range insts {
		revoke, stop := context.WithTimeout(cleanup, 10*time.Second)
		_, err := s.cfg.Egress.RevokeEgress(revoke, protocol.RevokeEgressRequest{
			SandboxID:  v.ID,
			InstanceID: inst.ID,
		})
		stop()
		revokeErr = errors.Join(revokeErr, err)
	}
	now := s.cfg.Clock()
	err = s.ledger.write(cleanup, s.db, nil, func(tx store.Tx) error {
		for _, inst := range insts {
			if inst.State != store.InstanceStateReleasing {
				if err := tx.MarkInstanceReleasing(inst.ID, now); err != nil {
					return err
				}
			}
		}
		if _, err := tx.CommitSandboxTransition(store.SandboxTransitionUpdate{
			Namespace:        v.Namespace,
			SandboxID:        v.ID,
			ExpectedRevision: v.Revision,
			NextState:        types.SandboxStateDestroyed,
			UpdatedAt:        now,
		}); err != nil {
			return err
		}
		if box.SleepSnapshotID != "" {
			if err := tx.MarkInternalSnapshotDeleting(box.SleepSnapshotID, now); err != nil {
				return err
			}
		}
		if revokeErr != nil {
			return nil
		}
		return e.CompleteTx(tx, response, now)
	})
	if err != nil {
		return nil, errors.Join(err, revokeErr)
	}
	s.collectSandbox(cleanup, v.ID)
	return response, revokeErr
}

func (s *Service) beginDestroy(ctx context.Context, box store.SandboxRecord, e *IdempotencyExecution) ([]store.InstanceRecord, error) {
	v := box.Sandbox
	now := s.cfg.Clock()
	var instances []store.InstanceRecord
	err := s.db.WriteTx(ctx, func(tx store.Tx) error {
		all, err := tx.ListUnreleasedInstances()
		if err != nil {
			return err
		}
		for _, inst := range all {
			if inst.SandboxID == v.ID {
				instances = append(instances, inst)
			}
		}
		if box.PendingOp != store.PendingOpNone {
			if err := tx.ClearSandboxPending(v.ID, now); err != nil {
				return err
			}
		}
		if _, err := tx.SetSandboxPending(store.SandboxPendingUpdate{
			Namespace:        v.Namespace,
			SandboxID:        v.ID,
			ExpectedRevision: v.Revision,
			PendingOp:        store.PendingOpDestroy,
			UpdatedAt:        now,
		}); err != nil {
			return err
		}
		return e.CrossedEffectTx(tx, now)
	})
	return instances, err
}

// Cleanup is retryable independently of the durable destroyed state. A blocked
// instance continues to pin any snapshot backing its private COW mappings.
func (s *Service) collectSandbox(ctx context.Context, id string) {
	var instances []store.InstanceRecord
	if err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		instances, err = r.ListReleasingInstances(-1)
		return err
	}); err != nil {
		return
	}
	for _, inst := range instances {
		if inst.SandboxID == id {
			_ = s.TeardownReleasingInstance(ctx, inst)
		}
	}
	s.snapshots.Lock()
	defer s.snapshots.Unlock()
	var snaps []store.SnapshotRecord
	if err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		snaps, err = r.ListDeletingSnapshots()
		return err
	}); err != nil {
		return
	}
	for _, snap := range snaps {
		if snap.InternalSandboxID == id {
			_ = s.reclaimSnapshot(ctx, snap.Snapshot.ID)
		}
	}
}
