package execution

import (
	"context"
	"sync"
)

// Runtime bundles the process-local lock domains, worker lifecycle, and
// admission gate shared across Haven control-plane services.
type Runtime struct {
	StoreWriteMu          *sync.Mutex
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
	registrationMu := new(sync.Mutex)
	return &Runtime{
		StoreWriteMu:          new(sync.Mutex),
		RegistrationMu:        registrationMu,
		ImageArtifactsMu:      new(sync.Mutex),
		Lifetime:              lifetime,
		Workers:               NewWorkers(lifetime),
		AdmissionGate:         NewAdmissionGate(registrationMu, lifetime, manualRecovery),
		VMLifecycleLocks:      new(KeyedLocks[string]),
		SandboxConfigLocks:    new(KeyedLocks[string]),
		SandboxLifecycleLocks: new(KeyedLocks[string]),
		SupplyLocks:           new(KeyedLocks[string]),
		NodeIdempotencyLocks:  new(KeyedLocks[string]),
	}
}
