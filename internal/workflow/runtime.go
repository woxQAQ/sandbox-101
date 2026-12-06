package workflow

import (
	"context"

	"github.com/woxQAQ/haven/internal/store"
)

// Runtime bundles only the cross-cutting workflow engine primitives shared
// across Haven control-plane services. Domain-specific locks belong to their
// owning services or application wiring, never on this struct.
type Runtime struct {
	Lifetime      *Lifetime
	Workers       *Workers
	AdmissionGate *AdmissionGate
	Dispatcher    *Dispatcher
	Monitor       *Monitor
	Finalizer     *Finalizer
	RetryIdentity *RetryIdentity
}

// NewRuntime creates a workflow Runtime anchored to parent and database.
func NewRuntime(parent context.Context, db *store.Database, manualRecovery bool, readView ReadPublicationView) *Runtime {
	lifetime := NewLifetime(parent)
	workers := NewWorkers(lifetime)
	if !manualRecovery && db != nil {
		workers.SetFailureHook(func(operationID string, err error) {
			RecordRetryBackoff(lifetime.Context(), db, operationID, err)
		})
	}
	gate := NewAdmissionGate(lifetime, manualRecovery)
	dispatcher := NewDispatcher(workers, manualRecovery, nil)
	monitor := NewMonitor(db, workers)
	return &Runtime{
		Lifetime:      lifetime,
		Workers:       workers,
		AdmissionGate: gate,
		Dispatcher:    dispatcher,
		Monitor:       monitor,
		Finalizer:     NewFinalizer(readView),
		RetryIdentity: newRetryIdentity(NewRepository(db), monitor),
	}
}
