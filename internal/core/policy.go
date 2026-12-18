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

func (s *Service) changeEgress(ctx context.Context, box store.SandboxRecord, policy types.EgressSpec, e *IdempotencyExecution) (json.RawMessage, error) {
	v := box.Sandbox
	switch v.State {
	case types.SandboxStatePaused:
		return s.persistPolicy(ctx, v, policy, e)
	case types.SandboxStateRunning:
	default:
		return nil, types.NewError(types.ErrCodeConflict, "set_egress.state", "", nil)
	}
	now := s.cfg.Clock()
	var inst store.InstanceRecord
	err := s.db.WriteTx(ctx, func(tx store.Tx) error {
		var err error
		inst, err = tx.GetLiveInstanceForSandbox(v.ID)
		if err != nil {
			return err
		}
		if inst.State != store.InstanceStateActive {
			return types.NewError(types.ErrCodeConflict, "set_egress.instance", "", nil)
		}
		_, err = tx.SetSandboxPending(store.SandboxPendingUpdate{
			Namespace:        v.Namespace,
			SandboxID:        v.ID,
			ExpectedRevision: v.Revision,
			PendingOp:        store.PendingOpSetEgress,
			UpdatedAt:        now,
		})
		if err != nil {
			return err
		}
		return e.CrossedEffectTx(tx, now)
	})
	if err != nil {
		return nil, err
	}
	updated, err := s.cfg.Egress.UpdateEgress(ctx, protocol.UpdateEgressRequest{
		Namespace:  v.Namespace,
		SandboxID:  v.ID,
		InstanceID: inst.ID,
		Egress:     policy,
	})
	// A correlated rejection proves the old policy remained in effect. A lost
	// reply does not, so we must not resume with an unverified policy.
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if de, ok := types.AsDomainError(err); ok && de.Code == types.ErrCodeInvalidInput {
		cleared := s.db.WriteTx(settle, func(tx store.Tx) error {
			if err := tx.ClearSandboxPending(v.ID, v.UpdatedAt); err != nil {
				return err
			}
			if e.record.Key == "" {
				return nil
			}
			return e.complete(tx, nil, de.Code, now)
		})
		if cleared == nil {
			return nil, err
		}
		err = errors.Join(err, cleared)
	}
	if err == nil && !updated.Updated {
		err = types.NewError(types.ErrCodeOutcomeUnknown, "set_egress.update", "", nil)
	}
	if err == nil {
		var response json.RawMessage
		response, err = s.persistPolicy(settle, v, policy, e)
		if err == nil {
			return response, nil
		}
	}
	return nil, errors.Join(err, s.failRunning(ctx, v, inst.ID, "egress policy unconfirmed"))
}

func (s *Service) persistPolicy(ctx context.Context, v types.Sandbox, policy types.EgressSpec, e *IdempotencyExecution) (json.RawMessage, error) {
	now := s.cfg.Clock()
	var response json.RawMessage
	err := s.db.WriteTx(ctx, func(tx store.Tx) error {
		box, err := tx.SetSandboxEgress(store.SetEgressUpdate{
			Namespace:        v.Namespace,
			SandboxID:        v.ID,
			ExpectedRevision: v.Revision,
			Egress:           policy,
			UpdatedAt:        now,
		})
		if err != nil {
			return err
		}
		response, err = completeSandbox(tx, e, box, now)
		return err
	})
	return response, err
}
