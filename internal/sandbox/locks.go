package sandbox

import "github.com/woxQAQ/silo/internal/syncx"

// Locks bundles the per-resource keyed locks shared by sandbox lifecycle
// mutations and dataplane admission.
//
// Lock acquisition order across control plane and dataplane (never reverse):
//
//  1. dataplane.wakeupLocks (auto-resume single-flight per sandbox)
//  2. Idem                  (idempotency-key scope)
//  3. Lifecycle             (sandbox lifecycle transitions: claim/pause/resume/release/fork)
//  4. Config                (sandbox policy/egress configuration and live dataplane admission)
//  5. VM                    (per-VM host start/stop/reconcile/quarantine)
//  6. store.WithWriteTx     (SQLite single-writer mutex)
type Locks struct {
	Lifecycle *syncx.KeyedLocks[string]
	Config    *syncx.KeyedLocks[string]
	VM        *syncx.KeyedLocks[string]
	Idem      *syncx.ScopedLocks
}

// NewLocks constructs a fresh sandbox lock bundle.
func NewLocks() *Locks {
	return &Locks{
		Lifecycle: new(syncx.KeyedLocks[string]),
		Config:    new(syncx.KeyedLocks[string]),
		VM:        new(syncx.KeyedLocks[string]),
		Idem:      new(syncx.ScopedLocks),
	}
}
