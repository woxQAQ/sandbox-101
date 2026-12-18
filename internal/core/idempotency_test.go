package core

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func idempotencyStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(t.Context(), store.Config{
		Path: filepath.Join(t.TempDir(), "state.db"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Error(err)
		}
	})
	return st
}

func createSpec(t *testing.T) IdempotencySpec {
	t.Helper()
	hash, err := HashRequest("Create", map[string]int{
		"cpu": 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	return IdempotencySpec{
		Namespace:   "a",
		Key:         "key",
		Op:          "Create",
		RequestHash: hash,
		NewTargetID: func() (string, error) {
			return "box1", nil
		},
	}
}

func requireIdempotencyCode(t *testing.T, err error, code types.ErrorCode) {
	t.Helper()
	if de, ok := types.AsDomainError(err); !ok || de.Code != code {
		t.Fatalf("want %s, got %v", code, err)
	}
}

// Signal when the follower has reached its cancellable wait.
type flightWaitContext struct {
	context.Context

	waiting chan struct{}
	once    sync.Once
}

func (ctx *flightWaitContext) Done() <-chan struct{} {
	ctx.once.Do(func() {
		close(ctx.waiting)
	})
	return ctx.Context.Done()
}

func TestIdempotencyFlights(t *testing.T) {
	c := NewIdempotencyCoordinator(idempotencyStore(t), time.Now)
	spec := createSpec(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() {
		close(release)
	})
	defer unblock()
	var calls atomic.Int32
	run := func(_ context.Context, e *IdempotencyExecution) (json.RawMessage, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return json.Marshal(e.TargetID())
	}
	type result struct {
		out IdempotencyOutcome
		err error
	}
	results := make(chan result, 2)
	launch := func(ctx context.Context) {
		go func() {
			out, err := c.Execute(ctx, spec, run)
			results <- result{out, err}
		}()
	}
	launch(ctx)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waiter := &flightWaitContext{
		Context: ctx,
		waiting: make(chan struct{}),
	}
	launch(waiter)
	select {
	case <-waiter.waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	mismatch := spec
	mismatch.RequestHash = []byte("different")
	conflict := make(chan error, 1)
	go func() {
		_, err := c.Execute(ctx, mismatch, run)
		conflict <- err
	}()
	select {
	case err := <-conflict:
		requireIdempotencyCode(t, err, types.ErrCodeConflict)
	case <-ctx.Done():
		t.Fatal("mismatch blocked behind leader")
	}
	other := spec
	other.Namespace = "b"
	if _, err := c.Execute(ctx, other, run); err != nil {
		t.Fatal(err)
	}
	unblock()
	for range 2 {
		select {
		case r := <-results:
			if r.err != nil || r.out.Replayed || string(r.out.ResponseJSON) != `"box1"` {
				t.Fatalf("flight: %+v %v", r.out, r.err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("executed %d callbacks across two namespaces", calls.Load())
	}
	_, err := c.Execute(ctx, mismatch, run)
	requireIdempotencyCode(t, err, types.ErrCodeConflict)
}

func unexpectedExecution(context.Context, *IdempotencyExecution) (json.RawMessage, error) {
	return nil, errors.New("operation executed again")
}

func TestIdempotencyRollbackAndReplay(t *testing.T) {
	st := idempotencyStore(t)
	c := NewIdempotencyCoordinator(st, time.Now)
	spec := createSpec(t)
	ctx := t.Context()
	retry := types.NewError(types.ErrCodeUnavailable, spec.Op, "", nil)
	response := json.RawMessage(`{"revision":1}`)
	for _, step := range []string{"cross", "complete", "commit"} {
		out, err := c.Execute(ctx, spec, func(ctx context.Context, e *IdempotencyExecution) (json.RawMessage, error) {
			err := st.WriteTx(ctx, func(tx store.Tx) error {
				if err := tx.UpsertNodeState(store.NodeState{
					BootID:    step,
					UpdatedAt: time.Now(),
				}); err != nil {
					return err
				}
				if step == "cross" {
					if err := e.CrossedEffectTx(tx, time.Now()); err != nil {
						return err
					}
				} else if err := e.CompleteTx(tx, response, time.Now()); err != nil {
					return err
				}
				if step != "commit" {
					return retry
				}
				return nil
			})
			return nil, err
		})
		if step != "commit" {
			if !errors.Is(err, retry) {
				t.Fatalf("rollback %s: %v", step, err)
			}
			continue
		}
		if err != nil || out.Replayed || string(out.ResponseJSON) != string(response) {
			t.Fatalf("commit: %+v %v", out, err)
		}
	}
	if err := st.ReadTx(ctx, func(tx store.Reader) error {
		state, err := tx.GetNodeState()
		if err == nil && state.BootID != "commit" {
			t.Errorf("business write lost: %+v", state)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	spec.NewTargetID = func() (string, error) {
		return "", errors.New("allocated on replay")
	}
	out, err := NewIdempotencyCoordinator(st, time.Now).Execute(ctx, spec, unexpectedExecution)
	if err != nil || !out.Replayed || out.TargetID != "box1" || string(out.ResponseJSON) != string(response) {
		t.Fatalf("replay: %+v %v", out, err)
	}
}

func TestIdempotencyCrossedRollback(t *testing.T) {
	st := idempotencyStore(t)
	spec := createSpec(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := func(ctx context.Context, e *IdempotencyExecution) (json.RawMessage, error) {
		if err := st.WriteTx(ctx, func(tx store.Tx) error {
			if err := tx.UpsertNodeState(store.NodeState{
				BootID:    e.TargetID(),
				UpdatedAt: time.Now(),
			}); err != nil {
				return err
			}
			return e.CrossedEffectTx(tx, time.Now())
		}); err != nil {
			return nil, err
		}
		err := st.WriteTx(ctx, func(tx store.Tx) error {
			if err := e.CompleteTx(tx, json.RawMessage("true"), time.Now()); err != nil {
				return err
			}
			return context.DeadlineExceeded
		})
		cancel()
		return nil, err
	}
	for i, fn := range []idempotentOperation{run, unexpectedExecution} {
		out, err := NewIdempotencyCoordinator(st, time.Now).Execute(ctx, spec, fn)
		requireIdempotencyCode(t, err, types.ErrCodeOutcomeUnknown)
		if out.Replayed != (i == 1) || out.TargetID != "box1" || types.ToAPIError(err, "").TargetID != "box1" || len(out.ResponseJSON) != 0 {
			t.Fatalf("attempt %d: %+v %v", i, out, err)
		}
		ctx = t.Context()
	}
	if err := st.ReadTx(ctx, func(tx store.Reader) error {
		rec, err := tx.GetIdempotency(spec.Namespace, spec.Key)
		if err == nil && (rec.Phase == store.IdempotencyCrossedEffect || rec.ErrorCode != types.ErrCodeOutcomeUnknown) {
			t.Errorf("interrupted operation still unresolved: %+v", rec)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestIdempotencyPersistedError(t *testing.T) {
	st := idempotencyStore(t)
	spec := createSpec(t)
	ctx := t.Context()
	err := st.WriteTx(ctx, func(tx store.Tx) error {
		now := time.Now()
		_, _, err := tx.ReserveIdempotency(store.IdempotencyRecord{
			Namespace:   spec.Namespace,
			Key:         spec.Key,
			Op:          spec.Op,
			RequestHash: spec.RequestHash,
			TargetID:    "original",
			CreatedAt:   now,
			UpdatedAt:   now,
		})
		if err != nil {
			return err
		}
		return tx.CompleteIdempotency(store.CompleteIdempotencyUpdate{
			Namespace: spec.Namespace,
			Key:       spec.Key,
			ErrorCode: types.ErrCodeConflict,
			UpdatedAt: now,
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := NewIdempotencyCoordinator(st, time.Now).Execute(ctx, spec, unexpectedExecution)
	requireIdempotencyCode(t, err, types.ErrCodeConflict)
	if !out.Replayed || out.TargetID != "original" {
		t.Fatalf("lost error binding: %+v", out)
	}
}

func TestImportCoalescerWaiterCancellation(t *testing.T) {
	c := NewImportCoalescer()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() {
		close(release)
	})
	defer unblock()
	result := make(chan error, 2)
	go func() {
		_, err := c.Do(ctx, "source", func(context.Context) (types.Image, error) {
			close(started)
			<-release
			return types.Image{
				Digest: "digest",
			}, nil
		})
		result <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	child, stop := context.WithCancel(ctx)
	defer stop()
	waiter := &flightWaitContext{
		Context: child,
		waiting: make(chan struct{}),
	}
	go func() {
		_, err := c.Do(waiter, "source", func(context.Context) (types.Image, error) {
			return types.Image{}, errors.New("duplicate import")
		})
		result <- err
	}()
	select {
	case <-waiter.waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	unblock()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestIdempotencyWithoutKey(t *testing.T) {
	c := NewIdempotencyCoordinator(idempotencyStore(t), time.Now)
	spec := createSpec(t)
	spec.Key = ""
	calls := 0
	for range 2 {
		out, err := c.Execute(t.Context(), spec, func(ctx context.Context, e *IdempotencyExecution) (json.RawMessage, error) {
			calls++
			if err := e.CrossedEffect(ctx); err != nil {
				return nil, err
			}
			if err := e.CrossedEffectTx(nil, time.Now()); err != nil {
				return nil, err
			}
			response, err := json.Marshal(e.TargetID())
			if err != nil {
				return nil, err
			}
			return response, e.CompleteTx(nil, response, time.Now())
		})
		if err != nil || out.Replayed || string(out.ResponseJSON) != `"box1"` {
			t.Fatalf("unkeyed: %+v %v", out, err)
		}
	}
	if calls != 2 {
		t.Fatalf("unkeyed calls: %d", calls)
	}
}
