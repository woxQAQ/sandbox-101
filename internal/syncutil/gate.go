package syncutil

import (
	"fmt"
	"sync/atomic"

	"github.com/woxQAQ/haven/internal/errs"
)

// AdmissionGate tracks process shutdown and operator drain state.
type AdmissionGate struct {
	lifetime *Lifetime
	draining atomic.Bool
}

// NewAdmissionGate constructs a shared admission gate bound to lifetime.
func NewAdmissionGate(lifetime *Lifetime) *AdmissionGate {
	return &AdmissionGate{
		lifetime: lifetime,
	}
}

// Check rejects new mutations once the daemon has started closing.
func (gate *AdmissionGate) Check() error {
	if gate == nil {
		return nil
	}
	if gate.lifetime != nil && gate.lifetime.Closing() {
		return fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
	}
	return nil
}

// CheckWorkload rejects new workload admissions while draining or closing.
func (gate *AdmissionGate) CheckWorkload() error {
	if err := gate.Check(); err != nil {
		return err
	}
	if gate.Draining() {
		return fmt.Errorf("%w: node is draining", errs.ErrConflict)
	}
	return nil
}

// Draining reports whether operator drain has closed new workload admission.
func (gate *AdmissionGate) Draining() bool {
	return gate != nil && gate.draining.Load()
}

// Drain marks the node as draining so new workload claims, forks, and refills are rejected.
func (gate *AdmissionGate) Drain() {
	if gate != nil {
		gate.draining.Store(true)
	}
}
