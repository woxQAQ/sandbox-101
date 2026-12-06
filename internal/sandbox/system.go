package sandbox

import (
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// SystemConfig freezes limits and process-local identities used across the
// sandbox domain.
type SystemConfig struct {
	CAPEM     string
	Epoch     string
	Capacity  ProvisionCapacity
	MaxTTL    time.Duration
	PausedTTL time.Duration
	Fault     func(string) error
}

// SystemDependencies supplies the runtime backends, shared execution primitives,
// and cross-domain collaborators required to assemble the sandbox subsystem.
type SystemDependencies struct {
	Backend                loomtypes.Backend
	Guest                  ActivationGuest
	Egress                 EgressBindings
	Runtime                *workflow.Runtime
	VMExecution            machine.VMExecution
	SandboxLifecycleLocks  *workflow.KeyedLocks[string]
	SandboxConfigLocks     *workflow.KeyedLocks[string]
	TenantIdempotencyLocks *workflow.IdempotencyLocks
	Connections            ConnectionRevoker
	Authentication         *auth.Authenticator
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
	backend        loomtypes.Backend
	guest          ActivationGuest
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
	resourceProofs := newResourceProofs(deps.SnapshotProofs)
	admissionPolicy := newAdmissionPolicy(cfg.MaxTTL, state.Credentials())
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
	captureCleanup := newCaptureCleanup(state, captureCleanupDependencies{
		VMExecution:   deps.VMExecution,
		AdmissionGate: rt.AdmissionGate,
		Inspector:     deps.Backend,
	}, cfg.Fault)
	captureDiscard := newCaptureDiscard(state, captureDiscardDependencies{
		VMExecution: deps.VMExecution,
		Lifetime:    rt.Lifetime,
		Proofs:      resourceProofs,
		Inspector:   deps.Backend,
	}, cfg.Fault)
	captures := newCaptures(state, capturesDependencies{
		VMExecution: deps.VMExecution,
		Lifetime:    rt.Lifetime,
		Backend:     deps.Backend,
	}, capturesOptions{
		SafetyBytes: cfg.Capacity.SafetyBytes,
		Fault:       cfg.Fault,
	})
	stops := newVMStops(state, vmStopsDependencies{
		VMExecution: deps.VMExecution,
		Lifetime:    rt.Lifetime,
		Proofs:      resourceProofs,
		Backend:     deps.Backend,
	}, cfg.Fault)
	vmReclamation := newVMReclamation(state, vmReclamationDependencies{
		VMExecution: deps.VMExecution,
		Lifetime:    rt.Lifetime,
		Proofs:      resourceProofs,
		Backend:     deps.Backend,
		Finalizer:   rt.Finalizer,
		WarmCustody: deps.WarmCustody,
	}, cfg.Fault)
	activations := newActivations(state, activationDependencies{
		VMGuards:           deps.VMExecution.VMGuards,
		SandboxConfigLocks: deps.SandboxConfigLocks,
		Lifetime:           rt.Lifetime,
		Proofs:             resourceProofs,
		Finalizer:          rt.Finalizer,
		WarmCustody:        deps.WarmCustody,
	}, activationOptions{
		Backend: deps.Backend,
		Guest:   deps.Guest,
		Egress:  deps.Egress,
		CAPEM:   cfg.CAPEM,
		Epoch:   cfg.Epoch,
		Fault:   cfg.Fault,
	})
	provisioning := newProvisioner(state, provisionDependencies{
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
	}, provisionOptions{
		Backend:  deps.Backend,
		Capacity: cfg.Capacity,
		Fault:    cfg.Fault,
	})
	lifecycle := newLifecycle(state, lifecycleDependencies{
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
	}, lifecycleOptions{
		Backend:   deps.Backend,
		MaxTTL:    cfg.MaxTTL,
		PausedTTL: cfg.PausedTTL,
		Fault:     cfg.Fault,
	})
	forks := newForks(state, forkDependencies{
		Shared:        shared,
		Proofs:        deps.SnapshotProofs,
		Provisioning:  provisioning,
		Captures:      captures,
		VMReclamation: vmReclamation,
		Lifecycle:     lifecycle,
	}, forkOptions{
		Backend:  deps.Backend,
		Guest:    deps.Guest,
		Capacity: cfg.Capacity,
		Fault:    cfg.Fault,
	})
	return &System{
		Catalog:         NewCatalog(db),
		AdmissionPolicy: admissionPolicy,
		Credentials:     newCredentials(state.Credentials(), rt.AdmissionGate, rt.Lifetime, DefaultMaxTenantCredentialVersions),
		OperationViews:  newOperationViews(db, rt.Monitor, deps.Authentication, state.Credentials()),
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
		backend:         deps.Backend,
		guest:           deps.Guest,
		shared:          shared,
		snapshotProofs:  deps.SnapshotProofs,
		resourceProofs:  resourceProofs,
		cfg:             cfg,
	}
}

// AttachSupply completes Sandboxes and CommandAdmission once the supply layer
// has been constructed on top of this System.
func (s *System) AttachSupply(warmClaims WarmClaimer, supply SupplyAdmitter) {
	s.Sandboxes = newSandboxes(s.state, sandboxDependencies{
		Shared:         s.shared,
		Backend:        s.backend,
		Guest:          s.guest,
		Fault:          s.cfg.Fault,
		SnapshotProofs: s.snapshotProofs,
		Activations:    s.Activations,
		WarmClaims:     warmClaims,
		Provisioning:   s.Provisioning,
	})
	s.CommandAdmission = newCommandAdmission(s.Sandboxes, s.Lifecycle, supply, s.Forks, s.shared.Runtime.Monitor)
}

// Shared exposes the shared guards and collaborators constructed for this System.
func (s *System) Shared() Shared {
	return s.shared
}

// ResourceProofs exposes the resource-proof facade bound to this System.
func (s *System) ResourceProofs() ResourceProofs {
	return s.resourceProofs
}
