package execution

import (
	"context"
	"sync"
)

// Runtime bundles the process-local lock domains, worker lifecycle, and
// admission gate shared across Haven control-plane services.
type Runtime struct {
	RegistrationMu        *sync.Mutex
	ImageArtifactsMu      *sync.Mutex
	Lifetime              *Lifetime
	Workers               *Workers
	AdmissionGate         AdmissionGate
	VMLifecycleLocks      *KeyedLocks[string]
	SandboxConfigLocks    *KeyedLocks[string]
	SandboxLifecycleLocks *KeyedLocks[string]
	SupplyLocks           *KeyedLocks[string]
	NodeIdempotencyLocks  *KeyedLocks[string]
}

// NewRuntime creates an initialized Runtime anchored to parent.
func NewRuntime(parent context.Context, manualRecovery bool) *Runtime {
	if parent == nil {
		parent = context.Background()
	}
	lifetime := NewLifetime(parent)
	return &Runtime{
		RegistrationMu:        new(sync.Mutex),
		ImageArtifactsMu:      new(sync.Mutex),
		Lifetime:              lifetime,
		Workers:               NewWorkers(lifetime),
		AdmissionGate:         NewAdmissionGate(lifetime, manualRecovery),
		VMLifecycleLocks:      new(KeyedLocks[string]),
		SandboxConfigLocks:    new(KeyedLocks[string]),
		SandboxLifecycleLocks: new(KeyedLocks[string]),
		SupplyLocks:           new(KeyedLocks[string]),
		NodeIdempotencyLocks:  new(KeyedLocks[string]),
	}
}
