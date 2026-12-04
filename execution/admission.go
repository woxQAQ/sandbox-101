package execution

import (
	"fmt"
	"sync/atomic"

	"github.com/woxQAQ/haven/internal/errs"
)

// AdmissionGate centralizes the process-local control-plane admission state:
// manual-recovery lockdown, shutdown closing, and operator draining.
// ManualRecovery is immutable for the store's lifetime; draining and closing
// are safe for concurrent reads and writes without holding unrelated locks.
type AdmissionGate struct {
	lifetime       *Lifetime
	draining       *atomic.Bool
	manualRecovery bool
}

// NewAdmissionGate constructs a shared admission gate bound to lifetime.
func NewAdmissionGate(lifetime *Lifetime, manualRecovery bool) AdmissionGate {
	return AdmissionGate{
		lifetime:       lifetime,
		draining:       new(atomic.Bool),
		manualRecovery: manualRecovery,
	}
}

// Check rejects new durable effects when the store is in manual recovery mode
// or the daemon has started closing.
func (gate AdmissionGate) Check() error {
	if gate.manualRecovery {
		return fmt.Errorf("%w: manual recovery mode does not authorize new effects", errs.ErrManualRecovery)
	}
	if gate.lifetime != nil && gate.lifetime.Closing() {
		return fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
	}
	return nil
}

// ManualRecovery reports whether the store was opened in operator-acknowledged
// manual recovery mode.
func (gate AdmissionGate) ManualRecovery() bool {
	return gate.manualRecovery
}

// Draining reports whether operator drain or shutdown has closed new workload admission.
func (gate AdmissionGate) Draining() bool {
	return gate.draining != nil && gate.draining.Load()
}

// Drain marks the node as draining so new workload claims, forks, and refills are rejected.
func (gate AdmissionGate) Drain() {
	if gate.draining != nil {
		gate.draining.Store(true)
	}
}
