package workflow

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
)

// Dispatcher routes operation IDs onto the shared Workers pool using one bound
// router function. Services inject a Dispatcher instead of duplicating local
// dispatch/routing wrappers.
type Dispatcher struct {
	mu             sync.RWMutex
	workers        *Workers
	manualRecovery bool
	route          func(operationID string) error
}

// NewDispatcher creates a Dispatcher bound to route. Pass route=nil during
// multi-phase wiring and call Bind before serving or resuming pending work.
func NewDispatcher(workers *Workers, manualRecovery bool, route func(operationID string) error) *Dispatcher {
	return &Dispatcher{
		workers:        workers,
		manualRecovery: manualRecovery,
		route:          route,
	}
}

// Bind installs the application's workflow router before startup reconciliation.
func (d *Dispatcher) Bind(route func(operationID string) error) {
	d.mu.Lock()
	d.route = route
	d.mu.Unlock()
}

// Context returns the daemon lifetime context shared by the underlying worker pool.
func (d *Dispatcher) Context() context.Context {
	if d == nil || d.workers == nil {
		return context.Background()
	}
	return d.workers.Context()
}

// Dispatch schedules operationID onto the worker pool if not already running.
// It is idempotent and safe to call from admissions, replays, and reconciliation.
func (d *Dispatcher) Dispatch(operationID string) bool {
	if d == nil || d.manualRecovery {
		return false
	}
	d.mu.RLock()
	route := d.route
	workers := d.workers
	d.mu.RUnlock()
	if workers == nil || route == nil {
		return false
	}
	return workers.Start(operationID, func() error {
		return route(operationID)
	})
}

const (
	retryBaseBackoff = 200 * time.Millisecond
	retryMaxBackoff  = 30 * time.Second
)

// backoffDelay computes bounded exponential backoff for the 1-indexed failure attempt.
func backoffDelay(attempts int64) time.Duration {
	if attempts <= 1 {
		return retryBaseBackoff
	}
	shift := min(attempts-1, 8)
	delay := retryBaseBackoff << shift
	if delay > retryMaxBackoff {
		return retryMaxBackoff
	}
	return delay
}

// RecordRetryBackoff increments the durable retry attempt counter and schedules
// next_retry_at on unfinished steps of operationID when a runner fails with a
// retryable error. Terminal steps and ErrManualRecovery/ErrConflict are untouched.
func RecordRetryBackoff(ctx context.Context, db store.TransactionalDB, operationID string, cause error) {
	if cause == nil || errors.Is(cause, context.Canceled) || errors.Is(cause, errs.ErrInterrupted) ||
		errors.Is(cause, errs.ErrManualRecovery) || errors.Is(cause, errs.ErrConflict) {
		return
	}
	_ = store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		repo := NewRepositoryInTx(tx)
		attempts, err := repo.MaxUnfinishedStepAttempts(ctx, operationID)
		if err != nil || attempts < 0 {
			return nil
		}
		next := time.Now().UTC().Add(backoffDelay(attempts + 1)).Format("2006-01-02T15:04:05.000Z")
		return repo.RecordOperationBackoff(ctx, operationID, next)
	})
}
