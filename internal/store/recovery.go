package store

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/store/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

func (r reader) GetNodeState() (NodeState, error) {
	row, err := r.q.GetNodeState(r.ctx)
	if err != nil {
		return NodeState{}, dbError(err)
	}
	updated, err := time.Parse(timestamp, row.UpdatedAt)
	return NodeState{
		BootID:    row.BootID,
		Draining:  row.Draining != 0,
		UpdatedAt: updated,
	}, err
}

func (t *transaction) UpsertNodeState(state NodeState) error {
	return dbError(t.q.UpsertNodeState(t.ctx, dbgen.UpsertNodeStateParams{
		BootID:    state.BootID,
		Draining:  flag(state.Draining),
		UpdatedAt: stamp(state.UpdatedAt),
	}))
}

func (r reader) GetIdempotency(ns, key string) (IdempotencyRecord, error) {
	row, err := r.q.GetIdempotency(r.ctx, dbgen.GetIdempotencyParams{
		Namespace:      ns,
		IdempotencyKey: key,
	})
	if err != nil {
		return IdempotencyRecord{}, dbError(err)
	}
	var d decoder
	rec := IdempotencyRecord{
		Namespace:   row.Namespace,
		Key:         row.IdempotencyKey,
		Op:          row.Op,
		RequestHash: row.RequestHash,
		TargetID:    row.TargetID,
		Phase:       IdempotencyPhase(row.Phase),
		ErrorCode:   types.ErrorCode(row.ErrorCode),
		CreatedAt:   d.date(row.CreatedAt),
		UpdatedAt:   d.date(row.UpdatedAt),
	}
	if row.ResponseJson != "" {
		rec.ResponseJSON = d.meta(row.ResponseJson)
	}
	return rec, d.err
}

func (t *transaction) ReserveIdempotency(rec IdempotencyRecord) (IdempotencyRecord, bool, error) {
	old, err := t.GetIdempotency(rec.Namespace, rec.Key)
	if err == nil {
		if old.Op != rec.Op || !bytes.Equal(old.RequestHash, rec.RequestHash) {
			return IdempotencyRecord{}, false, conflict("store.idempotency.request")
		}
		return old, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return IdempotencyRecord{}, false, err
	}
	rec.Phase = IdempotencyPreEffect
	rec.ResponseJSON = nil
	rec.ErrorCode = ""
	err = t.q.InsertIdempotency(t.ctx, dbgen.InsertIdempotencyParams{
		Namespace:      rec.Namespace,
		IdempotencyKey: rec.Key,
		Op:             rec.Op,
		RequestHash:    rec.RequestHash,
		TargetID:       rec.TargetID,
		Phase:          string(rec.Phase),
		CreatedAt:      stamp(rec.CreatedAt),
		UpdatedAt:      stamp(rec.UpdatedAt),
	})
	if err != nil {
		return IdempotencyRecord{}, false, dbError(err)
	}
	return rec, true, nil
}

func (t *transaction) MarkIdempotencyCrossedEffect(ns, key string, now time.Time) error {
	return changed(t.q.MarkIdempotencyCrossedEffect(t.ctx, dbgen.MarkIdempotencyCrossedEffectParams{
		Namespace:      ns,
		IdempotencyKey: key,
		UpdatedAt:      stamp(now),
	}))
}

func (t *transaction) CompleteIdempotency(u CompleteIdempotencyUpdate) error {
	if len(u.ResponseJSON) > 0 && !json.Valid(u.ResponseJSON) {
		return invalid("store.idempotency.response")
	}
	if u.ErrorCode != "" && !u.ErrorCode.Valid() {
		return invalid("store.idempotency.error")
	}
	return changed(t.q.CompleteIdempotency(t.ctx, dbgen.CompleteIdempotencyParams{
		Namespace:      u.Namespace,
		IdempotencyKey: u.Key,
		ResponseJson:   string(u.ResponseJSON),
		ErrorCode:      string(u.ErrorCode),
		UpdatedAt:      stamp(u.UpdatedAt),
	}))
}

func (t *transaction) DeletePreEffectIdempotency(ns, key string) error {
	return changed(t.q.DeletePreEffectIdempotency(t.ctx, dbgen.DeletePreEffectIdempotencyParams{
		Namespace:      ns,
		IdempotencyKey: key,
	}))
}

func (t *transaction) SealCrossedEffectIdempotency(now time.Time) (int64, error) {
	return t.q.SealCrossedEffectIdempotency(t.ctx, stamp(now))
}

func (r reader) ListPausedSandboxes() ([]SandboxRecord, error) {
	rows, err := r.q.ListPausedSandboxes(r.ctx)
	return records(rows, err, sandbox)
}

func (t *transaction) DeleteAllPreEffectIdempotency() error {
	return dbError(t.q.DeleteAllPreEffectIdempotency(t.ctx))
}

func (t *transaction) DiscardCapturingSnapshots(now time.Time) error {
	return dbError(t.q.DiscardCapturingSnapshots(t.ctx, stamp(now)))
}
