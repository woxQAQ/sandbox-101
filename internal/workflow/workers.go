package workflow

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/woxQAQ/haven/internal/errs"
)

const maxCompletedWorkerStates = 4096

// WorkerState is an atomic observation of one process-local runner. Completed
// distinguishes a successful nil result from an operation that has never run.
// It is not a durable operation status or a resource ownership proof.
type WorkerState struct {
	Active    bool
	Completed bool
	Err       error
	seq       uint64
}

type completedEntry struct {
	id  string
	seq uint64
}

// Workers deduplicates active runners per operation ID within the shared
// lifetime and delivers per-operation completion notifications without waking
// waiters on unrelated operations.
type Workers struct {
	mu        sync.Mutex
	lifetime  *Lifetime
	nextSeq   uint64
	states    map[string]WorkerState
	completed []completedEntry
	waiters   map[string]chan struct{}
	onFailure func(operationID string, err error)
}

func NewWorkers(lifetime *Lifetime) *Workers {
	return &Workers{
		lifetime: lifetime,
		states:   make(map[string]WorkerState),
		waiters:  make(map[string]chan struct{}),
	}
}

// SetFailureHook registers a callback invoked when a worker finishes with a
// retryable non-canceled error (for example to persist exponential backoff).
func (w *Workers) SetFailureHook(hook func(operationID string, err error)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.onFailure = hook
}

func (w *Workers) Context() context.Context {
	return w.lifetime.Context()
}

func (w *Workers) State(id string) WorkerState {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.states[id]
}

// Notify returns a channel closed the next time the worker for id finishes.
// Waiters on other operation IDs are not woken.
func (w *Workers) Notify(id string) <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	ch := w.waiters[id]
	if ch == nil {
		ch = make(chan struct{})
		w.waiters[id] = ch
	}
	return ch
}

// Start registers custody before launching the callback. The callback releases
// workflow guards before its result becomes observable here.
// No callback executes while the registry mutex is held by its caller.
func (w *Workers) Start(id string, run func() error) bool {
	w.mu.Lock()
	state := w.states[id]
	if state.Active || !w.lifetime.Begin() {
		w.mu.Unlock()
		return false
	}
	w.nextSeq++
	seq := w.nextSeq
	state.Active = true
	state.seq = seq
	w.states[id] = state
	w.mu.Unlock()
	go func() {
		defer w.lifetime.End()
		err := run()
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errs.ErrInterrupted) {
			slog.Warn("workflow runner deferred or failed", "operation", id, "error", err)
			w.mu.Lock()
			hook := w.onFailure
			w.mu.Unlock()
			if hook != nil {
				hook(id, err)
			}
		}
		w.mu.Lock()
		w.states[id] = WorkerState{
			Completed: true,
			Err:       err,
			seq:       seq,
		}
		w.completed = append(w.completed, completedEntry{
			id:  id,
			seq: seq,
		})
		for len(w.completed) > maxCompletedWorkerStates {
			oldest := w.completed[0]
			w.completed = w.completed[1:]
			// Only evict when no newer execution has replaced this entry.
			if current, ok := w.states[oldest.id]; ok && !current.Active && current.seq == oldest.seq {
				delete(w.states, oldest.id)
			}
		}
		if ch := w.waiters[id]; ch != nil {
			close(ch)
			delete(w.waiters, id)
		}
		w.mu.Unlock()
	}()
	return true
}
