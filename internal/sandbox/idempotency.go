package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
)

const idempotencyRetention = 24 * time.Hour

type idemSpec struct {
	ScopeID        string
	Key            string
	Action         string
	RejectDraining bool
	Request        any
}

// runIdempotent executes work directly when spec.Key is empty, or deduplicates
// it under (ScopeID, Key) in idempotency_keys when provided. When
// RejectDraining is true, already-completed replays still succeed while new
// requests fail with ErrExhausted without recording a key.
func runIdempotent[T any](
	ctx context.Context,
	s *Service,
	spec idemSpec,
	work func() (T, error),
) (T, error) {
	var zero T
	if spec.Key == "" {
		if spec.RejectDraining && s.admissionGate.Draining() {
			return zero, errs.Fail(syncutil.ErrDraining, "sandbox.idempotency.draining", slog.String("action", spec.Action))
		}
		return work()
	}
	if len(spec.Key) > 256 {
		return zero, errs.InvalidInput("sandbox.idempotency", "Idempotency-Key exceeds 256 bytes")
	}
	unlock := s.idemLocks.Lock(spec.ScopeID, spec.Key)
	defer unlock()

	reqHash := hashBytes(store.MarshalDoc(struct {
		Action string `json:"action"`
		Req    any    `json:"req"`
	}{spec.Action, spec.Request}))

	var cached []byte
	var replayed bool
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		existing, err := q.GetIdempotencyKey(ctx, dbgen.GetIdempotencyKeyParams{
			ScopeID: spec.ScopeID,
			IdemKey: spec.Key,
		})
		if err == nil {
			if existing.Action != spec.Action || existing.RequestHash != reqHash {
				return errs.Fail(ErrConflict, "sandbox.idempotency.request_mismatch", slog.String("action", spec.Action))
			}
			if existing.Status == "in_flight" {
				return errs.Fail(ErrConflict, "sandbox.idempotency.in_flight", slog.String("action", spec.Action))
			}
			cached = existing.Response
			replayed = true
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if spec.RejectDraining && s.admissionGate.Draining() {
			return errs.Fail(syncutil.ErrDraining, "sandbox.idempotency.draining", slog.String("action", spec.Action))
		}
		return store.RequireOne(q.InsertIdempotencyKey(ctx, dbgen.InsertIdempotencyKeyParams{
			ScopeID:     spec.ScopeID,
			IdemKey:     spec.Key,
			Action:      spec.Action,
			RequestHash: reqHash,
			CreatedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		}))
	}); err != nil {
		return zero, err
	}

	if replayed {
		var out T
		if len(cached) > 0 {
			if err := json.Unmarshal(cached, &out); err != nil {
				return zero, fmt.Errorf("decode cached idempotent response: %w", err)
			}
		}
		return out, nil
	}

	out, err := work()
	if err != nil {
		// Release key on failure so callers may retry cleanly.
		if delErr := store.WithWriteTx(context.Background(), s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).DeleteIdempotencyKey(context.Background(), dbgen.DeleteIdempotencyKeyParams{
				ScopeID: spec.ScopeID,
				IdemKey: spec.Key,
			})
			return err
		}); delErr != nil {
			slog.Warn("silo failed to release idempotency key after error", "scope", spec.ScopeID, "action", spec.Action, errs.LogAttr(delErr))
		}
		return zero, err
	}

	body := store.MarshalDoc(out)
	if updErr := store.WithWriteTx(context.Background(), s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).CompleteIdempotencyKey(context.Background(), dbgen.CompleteIdempotencyKeyParams{
			Response: body,
			ScopeID:  spec.ScopeID,
			IdemKey:  spec.Key,
		})
		return err
	}); updErr != nil {
		slog.Warn("silo failed to persist completed idempotency response", "scope", spec.ScopeID, "action", spec.Action, errs.LogAttr(updErr))
	}
	return out, nil
}
