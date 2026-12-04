package execution

import (
	"context"
	"sync"
)

const maxCompletedWorkerStates = 4096

// WorkerState is an atomic observation of one process-local runner. Completed
// distinguishes a successful nil result from an operation that has never run.
// It is not a durable operation status or a resource ownership proof.
type WorkerState struct {
	Active    bool
	Completed bool
	Err       error
}

// Workers deduplicates runners within the shared lifetime and notifies waiters
// when any worker completes, avoiding tight SQLite polling loops.
type Workers struct {
	mu        sync.Mutex
	lifetime  *Lifetime
	states    map[string]WorkerState
	completed []string
	notify    chan struct{}
}

func NewWorkers(lifetime *Lifetime) *Workers {
	return &Workers{
		lifetime: lifetime,
		states:   make(map[string]WorkerState),
		notify:   make(chan struct{}),
	}
}

func (w *Workers) Context() context.Context {
	return w.lifetime.Context()
}

func (w *Workers) State(id string) WorkerState {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.states[id]
}

// Notify returns a channel closed the next time any worker finishes.
func (w *Workers) Notify() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.notify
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
	state.Active = true
	w.states[id] = state
	w.mu.Unlock()
	go func() {
		defer w.lifetime.End()
		err := run()
		w.mu.Lock()
		w.states[id] = WorkerState{
			Completed: true,
			Err:       err,
		}
		w.completed = append(w.completed, id)
		for len(w.completed) > maxCompletedWorkerStates {
			oldest := w.completed[0]
			w.completed = w.completed[1:]
			if s, ok := w.states[oldest]; ok && !s.Active {
				delete(w.states, oldest)
			}
		}
		close(w.notify)
		w.notify = make(chan struct{})
		w.mu.Unlock()
	}()
	return true
}
