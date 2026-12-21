package core

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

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
	c := NewIdempotencyCoordinator(openTestStore(t), time.Now)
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
			if r.err != nil || string(r.out.ResponseJSON) != `"box1"` {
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

func unexpectedExecution(t *testing.T) idempotentOperation {
	return func(context.Context, *IdempotencyExecution) (json.RawMessage, error) {
		t.Fatal("operation executed again")
		return nil, nil
	}
}

func TestIdempotencyRollbackAndReplay(t *testing.T) {
	st := openTestStore(t)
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
		if err != nil || out.TargetID != "box1" || string(out.ResponseJSON) != string(response) {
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
	out, err := NewIdempotencyCoordinator(st, time.Now).Execute(ctx, spec, unexpectedExecution(t))
	if err != nil || out.TargetID != "box1" || string(out.ResponseJSON) != string(response) {
		t.Fatalf("replay: %+v %v", out, err)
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
