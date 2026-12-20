package core

import (
	"context"
	"encoding/json"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func (s *Service) CaptureSnapshot(ctx context.Context, namespace, key string, req types.CaptureSnapshotRequest) (types.Snapshot, error) {
	if err := req.Validate(); err != nil || namespace == "" {
		return types.Snapshot{}, types.NewError(types.ErrCodeInvalidInput, "capture", "", err)
	}
	hash, err := HashRequest("capture", req)
	if err != nil {
		return types.Snapshot{}, err
	}
	spec := IdempotencySpec{
		Namespace:   namespace,
		Key:         key,
		Op:          "capture",
		RequestHash: hash,
		NewTargetID: func() (string, error) {
			return s.cfg.IDGenerator("snap")
		},
	}
	out, err := s.idem.Execute(ctx, spec, func(ctx context.Context, e *IdempotencyExecution) (json.RawMessage, error) {
		release, err := s.locks.Acquire(ctx, req.SandboxID)
		if err != nil {
			return nil, err
		}
		defer release()
		return s.capture(ctx, namespace, req.SandboxID, e)
	})
	if err != nil {
		return types.Snapshot{}, err
	}
	var snap types.Snapshot
	err = json.Unmarshal(out.ResponseJSON, &snap)
	return snap, err
}

func (s *Service) GetSnapshot(ctx context.Context, namespace, id string) (types.Snapshot, error) {
	var rec store.SnapshotRecord
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		rec, err = r.GetSnapshot(namespace, id)
		return err
	})
	return rec.Snapshot, err
}

func (s *Service) ListSnapshots(ctx context.Context, namespace string, req types.ListSnapshotsRequest) (types.ListSnapshotsResponse, error) {
	var out types.ListSnapshotsResponse
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		rows, next, err := r.ListSnapshots(namespace, req)
		if err != nil {
			return err
		}
		out.Snapshots = make([]types.Snapshot, len(rows))
		out.NextCursor = next
		for i, rec := range rows {
			out.Snapshots[i] = rec.Snapshot
		}
		return nil
	})
	return out, err
}

func (s *Service) DeleteSnapshot(ctx context.Context, namespace, key string, req types.DeleteSnapshotRequest) error {
	if err := req.Validate(); err != nil || namespace == "" {
		return types.NewError(types.ErrCodeInvalidInput, "delete.snapshot", "", err)
	}
	hash, err := HashRequest("delete.snapshot", req)
	if err != nil {
		return err
	}
	id := req.SnapshotID
	spec := IdempotencySpec{
		Namespace:   namespace,
		Key:         key,
		Op:          "delete.snapshot",
		RequestHash: hash,
		NewTargetID: func() (string, error) {
			return id, nil
		},
	}
	_, err = s.idem.Execute(ctx, spec, func(ctx context.Context, e *IdempotencyExecution) (json.RawMessage, error) {
		s.snapshots.Lock()
		defer s.snapshots.Unlock()
		now := s.cfg.Clock()
		response := json.RawMessage(`{}`)
		err := s.db.WriteTx(ctx, func(tx store.Tx) error {
			rec, err := tx.GetSnapshot(namespace, id)
			if err != nil {
				return err
			}
			if rec.Snapshot.State != types.SnapshotStateReady {
				return types.NewError(types.ErrCodeConflict, "delete.snapshot", "", nil)
			}
			if err := tx.MarkSnapshotDeleting(namespace, id, now); err != nil {
				return err
			}
			return e.CrossedEffectTx(tx, now)
		})
		if err != nil {
			return nil, err
		}
		if err := s.cfg.Storage.RemoveSnapshot(ctx, id); err != nil {
			return nil, err
		}
		completed := s.cfg.Clock()
		return response, s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
			if err := tx.DeleteSnapshotRecord(id); err != nil {
				return err
			}
			return e.CompleteTx(tx, response, completed)
		})
	})
	return err
}

func (s *Service) reclaimSnapshot(ctx context.Context, id string) error {
	var n int64
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		n, err = r.CountUnreleasedInstancesForSnapshot(id)
		return err
	})
	if err != nil || n != 0 {
		return err
	}
	if err := s.cfg.Storage.RemoveSnapshot(ctx, id); err != nil {
		return err
	}
	return s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		return tx.DeleteSnapshotRecord(id)
	})
}

// An aborted capture remains charged until removal succeeds. Marking it
// deleting first makes a failed removal visible to the periodic collector.
func (s *Service) abortCapture(ctx context.Context, snap types.Snapshot) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	s.snapshots.Lock()
	defer s.snapshots.Unlock()
	now := s.cfg.Clock()
	if err := s.db.WriteTx(cleanup, func(tx store.Tx) error {
		rec, err := tx.GetSnapshot(snap.Namespace, snap.ID)
		if err != nil {
			return err
		}
		if rec.Snapshot.State != types.SnapshotStateCapturing {
			return types.NewError(types.ErrCodeConflict, "capture.abort", "", nil)
		}
		return tx.MarkSnapshotDeleting(snap.Namespace, snap.ID, now)
	}); err != nil {
		return err
	}
	return s.reclaimSnapshot(cleanup, snap.ID)
}
