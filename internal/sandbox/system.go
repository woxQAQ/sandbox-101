package sandbox

import (
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// SystemConfig freezes runtime backends, limits, and process-local identities
// used across the sandbox domain.
type SystemConfig struct {
	Backend   loomtypes.Backend
	Guest     ActivationGuest
	Egress    EgressBindings
	CAPEM     string
	Epoch     string
	Capacity  ProvisionCapacity
	MaxTTL    time.Duration
	PausedTTL time.Duration
	Fault     func(string) error
}

// SystemDependencies supplies the shared runtime primitives and cross-domain
// collaborators required to assemble the sandbox subsystem.
type SystemDependencies struct {
	Runtime                *workflow.Runtime
	VMExecution            machine.VMExecution
	SandboxLifecycleLocks  *workflow.KeyedLocks[string]
	SandboxConfigLocks     *workflow.KeyedLocks[string]
	TenantIdempotencyLocks *workflow.IdempotencyLocks
	Connections            ConnectionRevoker
	Authentication         *auth.Authentication
	SnapshotProofs         machine.SnapshotProofs
	DirectPolicies         *machine.DirectPolicies
	DirectBindings         *DirectBindings
	ChildOperations        *machine.ChildOperations
	WarmCustody            WarmPoolCustody
}

// System assembles the cohesive sandbox domain services (catalog, credentials,
// delivery views, VM operations, activation, lifecycle, and forks) behind a
// single constructor instead of exposing internal collaborator wiring to callers.
type System struct {
	Catalog          *Catalog
	AdmissionPolicy  *AdmissionPolicy
	Credentials      *Credentials
	OperationViews   *OperationViews
	DirectBindings   *DirectBindings
	CaptureCleanup   *CaptureCleanup
	CaptureDiscard   *CaptureDiscard
	Captures         *Captures
	Stops            *Stops
	VMReclamation    *VMReclamation
	Activations      *Activations
	Provisioning     *Provisioner
	Lifecycle        *Lifecycle
	Forks            *Forks
	Sandboxes        *Sandboxes
	CommandAdmission *CommandAdmission

	state          *store.State
	shared         Shared
	snapshotProofs machine.SnapshotProofs
	resourceProofs ResourceProofs
	cfg            SystemConfig
}

// NewSystem constructs the core sandbox subsystem. Callers that also assemble
// the supply pool finish wiring by calling AttachSupply.
func NewSystem(state *store.State, deps SystemDependencies, cfg SystemConfig) *System {
	rt := deps.Runtime
	db := state.Database()
	resourceProofs := NewResourceProofs(deps.SnapshotProofs)
	admissionPolicy := NewAdmissionPolicy(cfg.MaxTTL, state.Credentials())
	directBindings := deps.DirectBindings
	if directBindings == nil {
		directBindings = NewDirectBindings(db, deps.DirectPolicies)
	}
	shared := Shared{
		Runtime:                rt,
		SandboxLifecycleLocks:  deps.SandboxLifecycleLocks,
		SandboxConfigLocks:     deps.SandboxConfigLocks,
		TenantIdempotencyLocks: deps.TenantIdempotencyLocks,
		Connections:            deps.Connections,
		AdmissionPolicy:        admissionPolicy,
		DirectPolicies:         deps.DirectPolicies,
		ChildOperations:        deps.ChildOperations,
	}
	captureCleanup := NewCaptureCleanup(state, CaptureCleanupDependencies{
		VMExecution:   deps.VMExecution,
		AdmissionGate: rt.AdmissionGate,
		Inspector:     cfg.Backend,
	}, cfg.Fault)
	captureDiscard := NewCaptureDiscard(state, CaptureDiscardDependencies{
		VMExecution: deps.VMExecution,
		Lifetime:    rt.Lifetime,
		Proofs:      resourceProofs,
		Inspector:   cfg.Backend,
	}, cfg.Fault)
	captures := NewCaptures(state, CapturesDependencies{
		VMExecution: deps.VMExecution,
		Lifetime:    rt.Lifetime,
		Backend:     cfg.Backend,
	}, CapturesOptions{
		SafetyBytes: cfg.Capacity.SafetyBytes,
		Fault:       cfg.Fault,
	})
	stops := NewVMStops(state, VMStopsDependencies{
		VMExecution: deps.VMExecution,
		Lifetime:    rt.Lifetime,
		Proofs:      resourceProofs,
		Backend:     cfg.Backend,
	}, cfg.Fault)
	vmReclamation := NewVMReclamation(state, VMReclamationDependencies{
		VMExecution: deps.VMExecution,
		Lifetime:    rt.Lifetime,
		Proofs:      resourceProofs,
		Backend:     cfg.Backend,
		Finalizer:   rt.Finalizer,
		WarmCustody: deps.WarmCustody,
	}, cfg.Fault)
	activations := NewActivations(state, ActivationDependencies{
		VMGuards:           deps.VMExecution.VMGuards,
		SandboxConfigLocks: deps.SandboxConfigLocks,
		Lifetime:           rt.Lifetime,
		Proofs:             resourceProofs,
		Finalizer:          rt.Finalizer,
		WarmCustody:        deps.WarmCustody,
	}, ActivationOptions{
		Backend: cfg.Backend,
		Guest:   cfg.Guest,
		Egress:  cfg.Egress,
		CAPEM:   cfg.CAPEM,
		Epoch:   cfg.Epoch,
		Fault:   cfg.Fault,
	})
	provisioning := NewProvisioner(state, ProvisionDependencies{
		VMGuards:       deps.VMExecution.VMGuards,
		Lifetime:       rt.Lifetime,
		AdmissionGate:  rt.AdmissionGate,
		Dispatcher:     rt.Dispatcher,
		Workers:        rt.Workers,
		Proofs:         resourceProofs,
		Activations:    activations,
		DirectPolicies: deps.DirectPolicies,
		Finalizer:      rt.Finalizer,
		WarmCustody:    deps.WarmCustody,
	}, ProvisionOptions{
		Backend:  cfg.Backend,
		Capacity: cfg.Capacity,
		Fault:    cfg.Fault,
	})
	lifecycle := NewLifecycle(state, LifecycleDependencies{
		Shared:         shared,
		Proofs:         resourceProofs,
		Activations:    activations,
		WarmCustody:    deps.WarmCustody,
		Provisioning:   provisioning,
		Captures:       captures,
		Stops:          stops,
		VMReclamation:  vmReclamation,
		CaptureDiscard: captureDiscard,
		CaptureCleanup: captureCleanup,
	}, LifecycleOptions{
		Backend:   cfg.Backend,
		MaxTTL:    cfg.MaxTTL,
		PausedTTL: cfg.PausedTTL,
		Fault:     cfg.Fault,
	})
	forks := NewForks(state, ForkDependencies{
		Shared:        shared,
		Proofs:        deps.SnapshotProofs,
		Provisioning:  provisioning,
		Captures:      captures,
		VMReclamation: vmReclamation,
		Lifecycle:     lifecycle,
	}, ForkOptions{
		Backend:  cfg.Backend,
		Guest:    cfg.Guest,
		Capacity: cfg.Capacity,
		Fault:    cfg.Fault,
	})
	return &System{
		Catalog:         NewCatalog(db),
		AdmissionPolicy: admissionPolicy,
		Credentials:     NewCredentials(state.Credentials(), rt.AdmissionGate, rt.Lifetime, DefaultMaxTenantCredentialVersions),
		OperationViews:  NewOperationViews(db, rt.Monitor, deps.Authentication, state.Credentials()),
		DirectBindings:  directBindings,
		CaptureCleanup:  captureCleanup,
		CaptureDiscard:  captureDiscard,
		Captures:        captures,
		Stops:           stops,
		VMReclamation:   vmReclamation,
		Activations:     activations,
		Provisioning:    provisioning,
		Lifecycle:       lifecycle,
		Forks:           forks,
		state:           state,
		shared:          shared,
		snapshotProofs:  deps.SnapshotProofs,
		resourceProofs:  resourceProofs,
		cfg:             cfg,
	}
}

// AttachSupply completes Sandboxes and CommandAdmission once the supply layer
// has been constructed on top of this System.
func (s *System) AttachSupply(warmClaims WarmClaimer, supply SupplyAdmitter) {
	s.Sandboxes = NewSandboxes(s.state, SandboxDependencies{
		Shared:         s.shared,
		Backend:        s.cfg.Backend,
		Guest:          s.cfg.Guest,
		Fault:          s.cfg.Fault,
		SnapshotProofs: s.snapshotProofs,
		Activations:    s.Activations,
		WarmClaims:     warmClaims,
		Provisioning:   s.Provisioning,
	})
	s.CommandAdmission = NewCommandAdmission(s.Sandboxes, s.Lifecycle, supply, s.Forks, s.shared.Runtime.Monitor)
}

// Shared exposes the shared guards and collaborators constructed for this System.
func (s *System) Shared() Shared {
	return s.shared
}

// ResourceProofs exposes the resource-proof facade bound to this System.
func (s *System) ResourceProofs() ResourceProofs {
	return s.resourceProofs
}
