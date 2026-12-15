package sandbox

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Checkpoint creates a new resource, reusing suspended state without waking the VM.
// req.TTLSeconds sets an optional expiration deadline (0 never expires).
func (s *Service) Checkpoint(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	req types.CreateCheckpointRequest,
) (types.Checkpoint, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Checkpoint{}, errs.Fail(auth.ErrForbidden, "sandbox.checkpoint")
	}
	if sandboxID == "" {
		return types.Checkpoint{}, errs.InvalidInput("sandbox.checkpoint", "checkpoint requires sandbox_id")
	}
	if err := validateSnapshotTTL(req.TTLSeconds); err != nil {
		return types.Checkpoint{}, err
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Checkpoint{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  idemActionCheckpointCreate,
		Request: struct {
			SandboxID  string `json:"sandbox_id"`
			TTLSeconds int64  `json:"ttl_seconds,omitempty"`
		}{sandboxID, req.TTLSeconds},
	}, func(guard *idemGuard) (types.Checkpoint, error) {
		return s.checkpointLocked(ctx, principal, sandboxID, req.TTLSeconds, guard)
	})
}

func (s *Service) checkpointLocked(
	ctx context.Context,
	principal auth.Principal,
	sandboxID string,
	ttlSeconds int64,
	guard *idemGuard,
) (types.Checkpoint, error) {
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Checkpoint{}, err
	}
	if row.Fenced != 0 {
		return types.Checkpoint{}, errs.Fail(ErrConflict, "sandbox.checkpoint.fenced", slog.String("sandbox", sandboxID))
	}

	var checkpoint types.Checkpoint
	adopt := func(tx *sql.Tx, snap dbgen.Snapshot) error {
		var err error
		checkpoint, err = insertCheckpoint(ctx, dbgen.New(tx), snap, sandboxID, ttlSeconds)
		return err
	}
	switch row.State {
	case types.StateRunning:
		if !time.Now().UTC().Before(settings.Deadline) {
			return types.Checkpoint{}, errs.Fail(ErrConflict, "sandbox.checkpoint.lease_expired", slog.String("sandbox", sandboxID))
		}
		vm, err := s.loadVM(ctx, row.VmID)
		if err != nil {
			return types.Checkpoint{}, err
		}
		captured, err := s.captureVM(ctx, captureParams{
			VM:          vm,
			TenantID:    row.TenantID,
			Adopt:       adopt,
			ResumeAfter: true,
			Guard:       guard,
		})
		if err != nil {
			return types.Checkpoint{}, err
		}
		defer captured.ReleasePin()
		return checkpoint, nil

	case types.StatePaused:
		err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			snap, err := suspendedSnapshot(ctx, tx, row)
			if err != nil {
				return err
			}
			if err := adopt(tx, snap); err != nil {
				return err
			}
			guard.MarkMutated()
			return nil
		})
		if err != nil {
			return types.Checkpoint{}, err
		}
		return checkpoint, nil

	default:
		return types.Checkpoint{}, errs.Fail(ErrConflict, "sandbox.checkpoint.invalid_state",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
}

// DeleteCheckpoint releases only this checkpoint's reference.
func (s *Service) DeleteCheckpoint(ctx context.Context, principal auth.Principal, key, checkpointID string) error {
	return s.deleteResource(ctx, principal, key, resourceRef{
		kind: checkpointKind,
		id:   checkpointID,
	})
}

func insertCheckpoint(ctx context.Context, q *dbgen.Queries, snap dbgen.Snapshot, sourceID string, ttl int64) (types.Checkpoint, error) {
	if snap.State != "ready" || snap.TenantID == "" || sourceID == "" {
		return types.Checkpoint{}, ErrConflict
	}
	now := time.Now().UTC()
	c := dbgen.Checkpoint{
		ID:              newID("ckpt-"),
		TenantID:        snap.TenantID,
		SourceSandboxID: sourceID,
		SnapshotID:      snap.ID,
		CreatedAt:       now.Format(time.RFC3339Nano),
		ExpiresAt:       snapshotExpiresAt(now, ttl),
	}
	if err := store.RequireOne(q.InsertCheckpoint(ctx, dbgen.InsertCheckpointParams(c))); err != nil {
		return types.Checkpoint{}, err
	}
	return projectCheckpoint(c, snap)
}

func getCheckpoint(ctx context.Context, q *dbgen.Queries, p auth.Principal, id string) (dbgen.GetCheckpointRow, error) {
	row, err := q.GetCheckpoint(ctx, id)
	if err := checkResourceAccess(p, row.Checkpoint.TenantID, row.Checkpoint.ExpiresAt, err); err != nil {
		return dbgen.GetCheckpointRow{}, err
	}
	return row, nil
}

func projectCheckpoint(c dbgen.Checkpoint, snap dbgen.Snapshot) (types.Checkpoint, error) {
	created, err := time.Parse(time.RFC3339Nano, c.CreatedAt)
	if err != nil {
		return types.Checkpoint{}, err
	}
	return types.Checkpoint{
		ID:        c.ID,
		TenantID:  c.TenantID,
		SandboxID: c.SourceSandboxID,
		Image:     snap.ImageDigest,
		Shape:     snapshotShape(snap),
		CreatedAt: created,
		ExpiresAt: resourceExpiry(c.ExpiresAt),
	}, nil
}

func projectCheckpoints[T dbgen.ListCheckpointsRow | dbgen.ListTenantCheckpointsRow](rows []T, err error) ([]types.Checkpoint, error) {
	if err != nil {
		return nil, err
	}
	now := time.Now()
	out := make([]types.Checkpoint, 0, len(rows))
	for _, r := range rows {
		row := dbgen.ListCheckpointsRow(r)
		if resourceExpired(row.Checkpoint.ExpiresAt, now) {
			continue
		}
		view, err := projectCheckpoint(row.Checkpoint, row.Snapshot)
		if err != nil {
			return nil, err
		}
		out = append(out, view)
	}
	return out, nil
}
