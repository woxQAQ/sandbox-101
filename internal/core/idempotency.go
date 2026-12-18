package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// IdempotencySpec defines one namespace-partitioned write operation participating
// in Level 1 in-process coalescing and persisted 3-phase side-effect tracking.
type IdempotencySpec struct {
	Namespace   string
	Key         string
	Op          string
	RequestHash []byte
	NewTargetID func() (string, error)
}

// IdempotencyOutcome is the result returned by IdempotencyCoordinator.Execute.
type IdempotencyOutcome struct {
	ResponseJSON json.RawMessage
	TargetID     string
}

// IdempotencyExecution exposes the pre-bound deterministic TargetID and
// side-effect boundary transition to an idempotent operation callback.
type IdempotencyExecution struct {
	coordinator *IdempotencyCoordinator
	record      store.IdempotencyRecord
}

func (e *IdempotencyExecution) TargetID() string {
	return e.record.TargetID
}

// CrossedEffect commits the boundary before an irreversible physical effect.
func (e *IdempotencyExecution) CrossedEffect(ctx context.Context) error {
	if e.record.Key == "" {
		return nil
	}
	now := e.coordinator.clock()
	return e.coordinator.st.WriteTx(ctx, func(tx store.Tx) error {
		return e.CrossedEffectTx(tx, now)
	})
}

// CrossedEffectTx binds the boundary to the transaction reserving resources.
func (e *IdempotencyExecution) CrossedEffectTx(tx store.Tx, now time.Time) error {
	if e.record.Key == "" {
		return nil
	}
	return tx.MarkIdempotencyCrossedEffect(e.record.Namespace, e.record.Key, now)
}

// CompleteTx commits the response together with the final business writes.
func (e *IdempotencyExecution) CompleteTx(tx store.Tx, response json.RawMessage, now time.Time) error {
	if e.record.Key == "" {
		return nil
	}
	return e.complete(tx, response, "", now)
}

func (e *IdempotencyExecution) complete(tx store.Tx, response json.RawMessage, code types.ErrorCode, now time.Time) error {
	return tx.CompleteIdempotency(store.CompleteIdempotencyUpdate{
		Namespace:    e.record.Namespace,
		Key:          e.record.Key,
		ResponseJSON: response,
		ErrorCode:    code,
		UpdatedAt:    now,
	})
}

type flightKey struct {
	namespace string
	key       string
}

type flightRequest struct {
	op   string
	hash string
}

type flight[T any] struct {
	request flightRequest
	done    chan struct{}
	result  T
	err     error
}

type flights[T any] struct {
	mu     sync.Mutex
	active map[flightKey]*flight[T]
}

// The mutex protects membership only. Closing done publishes the leader's result.
func (g *flights[T]) do(ctx context.Context, key flightKey, request flightRequest, run func() (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	g.mu.Lock()
	if f := g.active[key]; f != nil {
		g.mu.Unlock()
		if f.request != request {
			return zero, types.NewError(types.ErrCodeConflict, request.op, "", nil)
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-f.done:
			return f.result, f.err
		}
	}
	if g.active == nil {
		g.active = make(map[flightKey]*flight[T])
	}
	f := &flight[T]{
		request: request,
		done:    make(chan struct{}),
		// A panicking leader must never publish a successful zero value.
		err: types.NewError(types.ErrCodeInternal, request.op, "", nil),
	}
	g.active[key] = f
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		delete(g.active, key)
		close(f.done)
		g.mu.Unlock()
	}()
	f.result, f.err = run()
	return f.result, f.err
}

// IdempotencyCoordinator coalesces namespace-scoped requests before store access.
type IdempotencyCoordinator struct {
	st       *store.Store
	clock    func() time.Time
	requests flights[IdempotencyOutcome]
}

func NewIdempotencyCoordinator(st *store.Store, clock func() time.Time) *IdempotencyCoordinator {
	if clock == nil {
		clock = time.Now
	}
	return &IdempotencyCoordinator{
		st:    st,
		clock: clock,
	}
}

// HashRequest hashes the operation and deterministic JSON separated by NUL.
func HashRequest(op string, req any) ([]byte, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(append([]byte(op+"\x00"), body...))
	return sum[:], nil
}

type idempotentOperation = func(context.Context, *IdempotencyExecution) (json.RawMessage, error)

// Execute bypasses both coalescing and persistence when no key is supplied.
func (c *IdempotencyCoordinator) Execute(ctx context.Context, spec IdempotencySpec, fn idempotentOperation) (IdempotencyOutcome, error) {
	run := func() (IdempotencyOutcome, error) {
		e := &IdempotencyExecution{
			coordinator: c,
			record: store.IdempotencyRecord{
				Namespace:   spec.Namespace,
				Key:         spec.Key,
				Op:          spec.Op,
				RequestHash: spec.RequestHash,
			},
		}
		return e.execute(ctx, spec, fn)
	}
	if spec.Key == "" {
		return run()
	}
	out, err := c.requests.do(ctx, flightKey{spec.Namespace, spec.Key}, flightRequest{spec.Op, string(spec.RequestHash)}, run)
	out.ResponseJSON = bytes.Clone(out.ResponseJSON)
	return out, err
}

// Look up replays before allocating an ID. ReserveIdempotency rechecks the
// binding under the writer lock after the generator returns.
func (c *IdempotencyCoordinator) lookup(ctx context.Context, spec IdempotencySpec) (store.IdempotencyRecord, error) {
	var rec store.IdempotencyRecord
	err := c.st.ReadTx(ctx, func(tx store.Reader) error {
		var err error
		rec, err = tx.GetIdempotency(spec.Namespace, spec.Key)
		return err
	})
	if isMissing(err) || rec.Phase == store.IdempotencyPreEffect {
		return store.IdempotencyRecord{}, nil
	}
	if err == nil && (rec.Op != spec.Op || !bytes.Equal(rec.RequestHash, spec.RequestHash)) {
		return store.IdempotencyRecord{}, types.NewError(types.ErrCodeConflict, spec.Op, "", nil)
	}
	return rec, err
}

func (e *IdempotencyExecution) execute(ctx context.Context, spec IdempotencySpec, fn idempotentOperation) (IdempotencyOutcome, error) {
	if spec.Key != "" && spec.NewTargetID != nil {
		old, err := e.coordinator.lookup(ctx, spec)
		if err != nil {
			return IdempotencyOutcome{}, err
		}
		if old.Key != "" {
			return recordedOutcome(old)
		}
	}
	if spec.NewTargetID != nil {
		id, err := spec.NewTargetID()
		if err != nil {
			return IdempotencyOutcome{}, err
		}
		e.record.TargetID = id
	}
	if spec.Key == "" {
		response, err := fn(ctx, e)
		return IdempotencyOutcome{
			TargetID:     e.TargetID(),
			ResponseJSON: response,
		}, err
	}
	reserved, err := e.reserve(ctx)
	if err != nil {
		return IdempotencyOutcome{}, err
	}
	if !reserved {
		return recordedOutcome(e.record)
	}
	response, err := fn(ctx, e)
	return e.finish(context.WithoutCancel(ctx), response, err)
}

func (e *IdempotencyExecution) reserve(ctx context.Context) (bool, error) {
	var reserved bool
	now := e.coordinator.clock()
	err := e.coordinator.st.WriteTx(ctx, func(tx store.Tx) error {
		// One coordinator owns the node writer. Any pre-effect row without a
		// matching in-process flight was abandoned before a physical effect.
		old, err := tx.GetIdempotency(e.record.Namespace, e.record.Key)
		if err != nil && !isMissing(err) {
			return err
		}
		if old.Phase == store.IdempotencyPreEffect {
			if err := tx.DeletePreEffectIdempotency(old.Namespace, old.Key); err != nil {
				return err
			}
		}
		e.record.CreatedAt, e.record.UpdatedAt = now, now
		e.record, reserved, err = tx.ReserveIdempotency(e.record)
		return err
	})
	return reserved, err
}

// A successful Tx method can still be rolled back by the enclosing transaction.
// Only the phase visible after the callback determines whether retry is safe.
func (e *IdempotencyExecution) finish(ctx context.Context, response json.RawMessage, cause error) (IdempotencyOutcome, error) {
	out := IdempotencyOutcome{
		TargetID: e.TargetID(),
	}
	now := e.coordinator.clock()
	err := e.coordinator.st.WriteTx(ctx, func(tx store.Tx) error {
		rec, err := tx.GetIdempotency(e.record.Namespace, e.record.Key)
		if err != nil {
			return err
		}
		if cause == nil && len(response) > 0 && !json.Valid(response) {
			cause = types.NewError(types.ErrCodeInternal, rec.Op, "", nil)
		}
		switch rec.Phase {
		case store.IdempotencyCompleted, store.IdempotencyOutcomeUnknown:
			out, cause = recordedOutcome(rec)
			return nil
		case store.IdempotencyPreEffect:
			if cause != nil {
				return tx.DeletePreEffectIdempotency(e.record.Namespace, e.record.Key)
			}
		case store.IdempotencyCrossedEffect:
			if cause != nil {
				cause = unknownOutcome(rec, cause)
				return e.complete(tx, nil, types.ErrCodeOutcomeUnknown, now)
			}
		}
		out.ResponseJSON = response
		return e.CompleteTx(tx, response, now)
	})
	if err != nil {
		return IdempotencyOutcome{
			TargetID: e.TargetID(),
		}, unknownOutcome(e.record, err)
	}
	return out, cause
}

func recordedOutcome(rec store.IdempotencyRecord) (IdempotencyOutcome, error) {
	out := IdempotencyOutcome{
		TargetID:     rec.TargetID,
		ResponseJSON: rec.ResponseJSON,
	}
	switch rec.Phase {
	case store.IdempotencyCrossedEffect, store.IdempotencyOutcomeUnknown:
		return out, unknownOutcome(rec, nil)
	}
	if rec.ErrorCode != "" {
		err := types.NewError(rec.ErrorCode, rec.Op, "", nil)
		err.Namespace, err.TargetID = rec.Namespace, rec.TargetID
		return out, err
	}
	return out, nil
}

func unknownOutcome(rec store.IdempotencyRecord, cause error) error {
	err := types.NewError(types.ErrCodeOutcomeUnknown, rec.Op, "", cause)
	err.Namespace, err.TargetID = rec.Namespace, rec.TargetID
	return err
}

// ImportCoalescer shares concurrent imports/pulls of the same canonical input
// or single-platform digest. Individual waiter cancellations detach only that
// caller; the underlying in-flight context is canceled only when all active
// waiters for that flight have canceled.
type ImportCoalescer struct {
	mu     sync.Mutex
	active map[string]*imageFlight
}

type imageFlight struct {
	waiters int
	cancel  context.CancelFunc
	done    chan struct{}
	image   types.Image
	err     error
}

func NewImportCoalescer() *ImportCoalescer {
	return &ImportCoalescer{
		active: make(map[string]*imageFlight),
	}
}

func (c *ImportCoalescer) Do(ctx context.Context, key string, fn func(context.Context) (types.Image, error)) (types.Image, error) {
	img, _, err := c.join(ctx, key, fn)
	return img, err
}

// The owner transfers any staged files to the shared operation, even if its
// own caller subsequently detaches. Other callers retain their private files.
func (c *ImportCoalescer) join(ctx context.Context, key string, fn func(context.Context) (types.Image, error)) (types.Image, bool, error) {
	if err := ctx.Err(); err != nil {
		return types.Image{}, false, err
	}
	c.mu.Lock()
	f := c.active[key]
	owner := f == nil
	if owner {
		shared, cancel := context.WithCancel(context.WithoutCancel(ctx))
		f = &imageFlight{
			cancel: cancel,
			done:   make(chan struct{}),
		}
		c.active[key] = f
		go func() {
			defer cancel()
			f.image, f.err = fn(shared)
			c.mu.Lock()
			delete(c.active, key)
			close(f.done)
			c.mu.Unlock()
		}()
	} else if f.waiters == 0 {
		// The abandoned operation still owns its importing row until teardown.
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return types.Image{}, false, ctx.Err()
		case <-f.done:
			return c.join(ctx, key, fn)
		}
	}
	f.waiters++
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		c.mu.Lock()
		f.waiters--
		last := f.waiters == 0
		c.mu.Unlock()
		if last {
			f.cancel()
			<-f.done
		}
		return types.Image{}, owner, ctx.Err()
	case <-f.done:
		img := f.image
		img.DefaultGuest.Env = maps.Clone(img.DefaultGuest.Env)
		return img, owner, f.err
	}
}
