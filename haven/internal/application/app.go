package application

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"time"

	"github.com/woxQAQ/haven/audit"
	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/dataplane"
	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/gc"
	"github.com/woxQAQ/haven/guest"
	image "github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/publication"
	"github.com/woxQAQ/haven/internal/reconcile"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/node"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

// Options requires an explicit host-effects implementation. The daemon
// command supplies loom/host; fixtures inject their own owned runtime state.
type Options struct {
	// Context is the parent context for application workers. Nil uses context.Background().
	Context context.Context
	// StateDir is the private directory holding the database, node key, and managed resources.
	StateDir string
	// Initialize creates a new store in a missing or empty StateDir.
	// When false, Open requires an existing store.
	Initialize bool
	// Backend is the required runtime for host-side VM and resource operations.
	Backend loom.Backend
	// MaxMemoryMiB caps total VM memory reservations on this node and must be positive.
	MaxMemoryMiB int64
	// MaxVCPUs caps total vCPU reservations on this node and must be positive.
	MaxVCPUs int
	// SafetyBytes is the minimum free disk space to preserve when admitting
	// storage reservations. It must be nonnegative.
	SafetyBytes int64
	// Guest provides the guest-agent RPCs for activation, template preparation, and workload access.
	Guest guest.Agent
	// Egress supplies an existing egress manager that App.Close will close.
	// Set at most one of Egress and EgressFactory.
	Egress Egress
	// EgressFactory receives host callbacks and returns the egress manager and
	// its PEM-encoded CA certificate before startup reconciliation.
	EgressFactory func(EgressCallbacks) (Egress, string, error)
	// AdminToken is the bearer token for root API access. An empty value disables this authentication path.
	AdminToken string
	// CAPEM is the egress CA certificate sent to guests during activation.
	// EgressFactory supplies this value when configured.
	CAPEM string
	// MaxTTL caps a running sandbox lease. Nonpositive values default to one hour.
	MaxTTL time.Duration
	// PausedTTL sets the initial paused lease and caps each renewal. Nonpositive values default to 24 hours.
	PausedTTL time.Duration
	// Interval records the configured maintenance cadence. Open defaults it to one second when nonpositive.
	// The daemon schedules its ticker from config.Daemon.MaintenanceInterval.
	Interval time.Duration
	// MaxWarm caps each configured warm-pool target. Nonpositive values default to 32.
	MaxWarm int
	// WarmTargets is the deployment's desired unclaimed warm supply, keyed by
	// tenant and published snapshot.
	WarmTargets []supply.WarmTarget
	// AuditMaxBytes caps one egress audit segment before rotation. Nonpositive
	// values default to 16 MiB.
	AuditMaxBytes int64
	// Fault is an optional test hook that returns an injected error at a named workflow point.
	Fault func(string) error
}

// App assembles the single store, shared execution mechanisms and business
// services. Components own their use cases; App owns final shutdown order.
type App struct {
	Authentication   *authorization.Authentication
	Availability     *execution.Availability
	Catalog          *sandbox.Catalog
	OperationMonitor *operation.Monitor
	OperationViews   *sandbox.OperationViews
	Tenants          *authorization.Tenants
	SnapshotDeletion *machine.SnapshotDeletion
	CaptureDiscard   *machine.CaptureDiscard
	Captures         *machine.Captures
	Stops            *machine.Stops
	DirectPolicies   *machine.DirectPolicies
	DirectBindings   *sandbox.DirectBindings
	VMReclamation    *machine.VMReclamation
	SupplyCleanup    *supply.SupplyCleanup
	GC               *gc.Collector
	Provisioning     *sandbox.Provisioner
	Supply           *supply.Supply
	Lifecycle        *sandbox.Lifecycle
	Sandboxes        *sandbox.Sandboxes
	Forks            *sandbox.Forks
	Dataplane        *dataplane.Plane
	Audits           *dataplane.Audits
	ProxySockets     *dataplane.ProxySockets
	auditLog         *audit.Writer
	Node             *node.Service
	CommandAdmission *sandbox.CommandAdmission
	Reconcile        *reconcile.Coordinator

	WarmClaims      *sandbox.WarmClaims
	ChildOperations *machine.ChildOperations
	CommandIdentity *operation.RetryIdentity
	AdmissionPolicy *sandbox.AdmissionPolicy
	Activations     *sandbox.Activations
	Images          *image.Images
	CaptureCleanup  *machine.CaptureCleanup

	Ephemeral      *ephemeral.Registry
	Options        Options
	State          *store.State
	ctx            context.Context
	Lifetime       *execution.Lifetime
	StoreWriteMu   execution.Guard
	registrationMu execution.Guard
	Workers        *execution.Workers
}

// Open opens the store at opts.StateDir and runs startup reconciliation, which
// dispatches pending workflows and reconciles data-plane bindings. The caller
// must close the returned App to drain workers and release the store writer lock.
func Open(opts Options) (*App, error) {
	finalizer := operation.NewFinalizer(publication.Project)

	if opts.Backend == nil || opts.MaxMemoryMiB <= 0 || opts.MaxVCPUs <= 0 || opts.SafetyBytes < 0 {
		return nil, fmt.Errorf("%w: runtime and positive host budgets are required", errs.ErrInvalid)
	}
	if opts.MaxTTL <= 0 {
		opts.MaxTTL = time.Hour
	}
	if opts.PausedTTL <= 0 {
		opts.PausedTTL = 24 * time.Hour
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Second
	}
	if opts.MaxWarm <= 0 {
		opts.MaxWarm = 32
	}
	if err := supply.ValidateWarmTargets(opts.WarmTargets, opts.MaxWarm); err != nil {
		return nil, fmt.Errorf("%w: %s", errs.ErrInvalid, err)
	}
	if opts.Egress != nil && opts.EgressFactory != nil {
		return nil, fmt.Errorf("%w: egress and egress factory are mutually exclusive", errs.ErrInvalid)
	}
	state, err := openStore(opts.StateDir, opts.Initialize)
	if err != nil {
		return nil, err
	}
	parent := opts.Context
	if parent == nil {
		parent = context.Background()
	}
	lifetime := execution.NewLifetime(parent)
	workers := execution.NewWorkers(lifetime)
	storeWriteMu := new(sync.Mutex)
	registrationMu := new(sync.Mutex)
	imageArtifactsMu := new(sync.Mutex)
	vmGuards := machine.VMGuards{
		StoreWriteMu:   storeWriteMu,
		LifecycleLocks: new(execution.KeyedLocks[string]),
	}
	vmExecution := machine.VMExecution{
		VMGuards: vmGuards,
		Workers:  workers,
	}
	sandboxConfigLocks := new(execution.KeyedLocks[string])
	sandboxLifecycleLocks := new(execution.KeyedLocks[string])
	supplyLocks := new(execution.KeyedLocks[string])
	tenantIdempotencyLocks := new(operation.IdempotencyLocks)
	nodeIdempotencyLocks := new(execution.KeyedLocks[string])
	admissionGate := execution.NewAdmissionGate(registrationMu, lifetime, state.ManualRecovery())
	snapshotProofs := machine.NewSnapshotProofs(state.Directory(), opts.Backend)
	resourceProofs := machine.NewResourceProofs(snapshotProofs, sandbox.ActivationProofs{})
	authentication := authorization.NewAuthentication(opts.AdminToken, authorization.New(state.Database()), sandbox.NewCapabilityLookup(state.Database()))
	operations := operation.NewMonitor(state.Database(), workers)
	registry := ephemeral.New()
	commandIdentity := operation.NewRetryIdentity(operation.New(state.Database()), operations)
	service := &App{
		Authentication:   authentication,
		Availability:     execution.NewAvailability(registrationMu),
		registrationMu:   registrationMu,
		CommandIdentity:  commandIdentity,
		AdmissionPolicy:  sandbox.NewAdmissionPolicy(opts.MaxTTL, registry, state.Credentials()),
		Catalog:          sandbox.NewCatalog(state.Database()),
		OperationMonitor: operations,
		OperationViews:   sandbox.NewOperationViews(state.Database(), operations, authentication, state.Credentials()),
		Tenants: authorization.NewTenants(authorization.New(state.Database()), authorization.TenantDependencies{
			StoreWriteMu:   storeWriteMu,
			Lifetime:       lifetime,
			ManualRecovery: state.ManualRecovery(),
		}),
		StoreWriteMu: storeWriteMu,
		Ephemeral:    registry,
		Options:      opts,
		State:        state,
		ctx:          lifetime.Context(),
		Lifetime:     lifetime,
		Workers:      workers,
	}
	service.Images = image.NewImages(state, image.ImageDependencies{
		StoreWriteMu:         storeWriteMu,
		ImageArtifactsMu:     imageArtifactsMu,
		NodeIdempotencyLocks: nodeIdempotencyLocks,
		AdmissionGate:        admissionGate,
		Workers:              workers,
	}, image.ImageOptions{
		SafetyBytes: opts.SafetyBytes,
		Fault:       opts.Fault,
	})
	service.SnapshotDeletion = machine.NewSnapshotDeletion(state, machine.SnapshotDeletionDependencies{
		Proofs:       snapshotProofs,
		StoreWriteMu: storeWriteMu,
		Lifetime:     lifetime,
		Workers:      workers,
		Usage:        supply.ResourceUsage{},
	}, opts.Fault)
	service.CaptureCleanup = machine.NewCaptureCleanup(state, machine.CaptureCleanupDependencies{
		VMExecution:   vmExecution,
		AdmissionGate: admissionGate,
		Inspector:     opts.Backend,
		Ownership:     sandbox.OwnershipProofs{},
	}, opts.Fault)
	service.CaptureDiscard = machine.NewCaptureDiscard(state, machine.CaptureDiscardDependencies{
		VMExecution: vmExecution,
		Lifetime:    lifetime,
		Proofs:      resourceProofs,
		Inspector:   opts.Backend,
		Ownership:   sandbox.CaptureDiscardProofs{},
	}, opts.Fault)
	service.Captures = machine.NewCaptures(state, machine.CapturesDependencies{
		VMExecution: vmExecution,
		Lifetime:    lifetime,
		Backend:     opts.Backend,
		Ownership:   sandbox.OwnershipProofs{},
	}, machine.CapturesOptions{
		SafetyBytes: opts.SafetyBytes,
		Fault:       opts.Fault,
	})
	service.Stops = machine.NewVMStops(state, machine.VMStopsDependencies{
		VMExecution: vmExecution,
		Lifetime:    lifetime,
		Proofs:      resourceProofs,
		Backend:     opts.Backend,
		Ownership:   sandbox.StopProofs{},
	}, opts.Fault)
	service.DirectPolicies = machine.NewDirectPolicies(state, machine.DirectPoliciesDependencies{
		StoreWriteMu:       storeWriteMu,
		SandboxConfigLocks: sandboxConfigLocks,
		Proofs:             resourceProofs,
		Backend:            opts.Backend,
	}, opts.Fault)
	service.DirectBindings = sandbox.NewDirectBindings(state.Database(), service.DirectPolicies)
	service.VMReclamation = machine.NewVMReclamation(state, machine.VMReclamationDependencies{
		VMExecution: vmExecution,
		Lifetime:    lifetime,
		Proofs:      resourceProofs,
		Backend:     opts.Backend,
		Finalizer:   finalizer,
		Ownership:   sandbox.VMReclamationProofs{},
		Handoff:     sandbox.VMReclamationParticipant{},
		Usage:       supply.ResourceUsage{},
	}, opts.Fault)
	warmQueue := supply.NewWarmQueue()
	service.SupplyCleanup = supply.NewSupplyCleanup(state, supply.SupplyCleanupDependencies{
		StoreWriteMu:         storeWriteMu,
		SupplyLocks:          supplyLocks,
		NodeIdempotencyLocks: nodeIdempotencyLocks,
		AdmissionGate:        admissionGate,
		Workers:              workers,
		Proofs:               resourceProofs,
		Stops:                service.Stops,
		Captures:             service.CaptureDiscard,
		VMReclamation:        service.VMReclamation,
		WarmQueue:            warmQueue,
		Ownership:            sandbox.SupplyCleanupProofs{},
	}, opts.Fault)
	service.GC = gc.NewCollector(state, gc.CollectorDependencies{
		StoreWriteMu:         storeWriteMu,
		ImageArtifactsMu:     imageArtifactsMu,
		NodeIdempotencyLocks: nodeIdempotencyLocks,
		AdmissionGate:        admissionGate,
		Workers:              workers,
		Proofs:               snapshotProofs,
		OperationMonitor:     service.OperationMonitor,
		Images:               service.Images,
		Supply:               service.SupplyCleanup,
		Snapshots:            service.SnapshotDeletion,
		Raw:                  service.CaptureCleanup,
		WarmTargets:          opts.WarmTargets,
	}, opts.Fault)
	if opts.AuditMaxBytes <= 0 {
		opts.AuditMaxBytes = 16 << 20
	}
	auditLog, err := audit.Open(filepath.Join(state.Directory(), "audit"), opts.AuditMaxBytes)
	if err != nil {
		closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		return nil, errors.Join(err, service.Close(closeCtx))
	}
	audits := dataplane.NewAudits(auditLog, storeWriteMu, lifetime, state.ManualRecovery())
	proxySockets := dataplane.NewProxySockets(state, lifetime.Context(), opts.Backend)
	service.Audits = audits
	service.ProxySockets = proxySockets
	service.auditLog = auditLog
	if opts.EgressFactory != nil {
		bindings := service.DirectBindings
		service.Options.Egress, service.Options.CAPEM, err = opts.EgressFactory(EgressCallbacks{
			Audit:              audits.Audit,
			PrepareProxySocket: proxySockets.PrepareProxySocket,
			RecoverStaleSocket: proxySockets.RecoverStaleSocket,
			BindVerifiedDirect: bindings.BindVerifiedDirect,
		})
		if err != nil {
			closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			return nil, errors.Join(err, service.Close(closeCtx))
		}
	}
	service.Activations = sandbox.NewActivations(state, sandbox.ActivationDependencies{
		VMGuards:           vmGuards,
		SandboxConfigLocks: sandboxConfigLocks,
		Lifetime:           lifetime,
		Registry:           service.Ephemeral,
		Proofs:             resourceProofs,
		Finalizer:          finalizer,
	}, sandbox.ActivationOptions{
		Backend: opts.Backend,
		Guest:   opts.Guest,
		Egress:  service.Options.Egress,
		CAPEM:   service.Options.CAPEM,
		Epoch:   registry.Epoch(),
		Fault:   opts.Fault,
	})
	service.Provisioning = sandbox.NewProvisioner(state, sandbox.ProvisionDependencies{
		VMGuards:       vmGuards,
		Lifetime:       lifetime,
		AdmissionGate:  admissionGate,
		Workers:        workers,
		Registry:       service.Ephemeral,
		Proofs:         resourceProofs,
		Activations:    service.Activations,
		DirectPolicies: service.DirectPolicies,
		Finalizer:      finalizer,
		Ownership:      sandbox.ProvisionProofs{},
		Handoff:        sandbox.ProvisionTxParticipant{},
	}, sandbox.ProvisionOptions{
		Backend: opts.Backend,
		Capacity: sandbox.ProvisionCapacity{
			MaxMemoryMiB: opts.MaxMemoryMiB,
			MaxVCPUs:     opts.MaxVCPUs,
			SafetyBytes:  opts.SafetyBytes,
		},
		Fault: opts.Fault,
	})
	service.ChildOperations = machine.NewChildOperations(state, storeWriteMu, lifetime.Context())
	service.Supply = supply.NewSupply(state, supply.SupplyDependencies{
		VMGuards:               vmGuards,
		SupplyLocks:            supplyLocks,
		WarmQueue:              warmQueue,
		TenantIdempotencyLocks: tenantIdempotencyLocks,
		AdmissionGate:          admissionGate,
		Workers:                workers,
		Proofs:                 resourceProofs,
		Finalizer:              finalizer,
		Commands:               commandIdentity,
		Ownership:              sandbox.OwnershipProofs{},
		Availability:           service.Availability,
		Provisioning:           service.Provisioning,
		Captures:               service.Captures,
		VMReclamation:          service.VMReclamation,
		DirectPolicies:         service.DirectPolicies,
		ChildOperations:        service.ChildOperations,
	}, supply.SupplyOptions{
		Backend:     opts.Backend,
		Guest:       opts.Guest,
		MaxWarm:     opts.MaxWarm,
		WarmTargets: opts.WarmTargets,
		Fault:       opts.Fault,
	})
	service.WarmClaims = sandbox.NewWarmClaims(state, sandbox.WarmClaimDependencies{
		StoreWriteMu:          storeWriteMu,
		SandboxLifecycleLocks: sandboxLifecycleLocks,
		SandboxConfigLocks:    sandboxConfigLocks,
		AdmissionGate:         admissionGate,
		Workers:               workers,
		Registry:              registry,
		Proofs:                resourceProofs,
		Finalizer:             finalizer,
		Activations:           service.Activations,
		Provisioning:          service.Provisioning,
		VMReclamation:         service.VMReclamation,
		DirectPolicies:        service.DirectPolicies,
		ChildOperations:       service.ChildOperations,
		WarmQueue:             warmQueue,
	}, opts.Fault)
	service.Lifecycle = sandbox.NewLifecycle(state, sandbox.LifecycleDependencies{
		StoreWriteMu:           storeWriteMu,
		TenantIdempotencyLocks: tenantIdempotencyLocks,
		SandboxLifecycleLocks:  sandboxLifecycleLocks,
		SandboxConfigLocks:     sandboxConfigLocks,
		AdmissionGate:          admissionGate,
		Workers:                workers,
		Registry:               registry,
		Proofs:                 resourceProofs,
		Finalizer:              finalizer,
		CommandIdentity:        commandIdentity,
		AdmissionPolicy:        service.AdmissionPolicy,
		Activations:            service.Activations,
		WarmClaims:             service.WarmClaims,
		Provisioning:           service.Provisioning,
		Captures:               service.Captures,
		Stops:                  service.Stops,
		VMReclamation:          service.VMReclamation,
		CaptureDiscard:         service.CaptureDiscard,
		CaptureCleanup:         service.CaptureCleanup,
		DirectPolicies:         service.DirectPolicies,
		ChildOperations:        service.ChildOperations,
	}, sandbox.LifecycleOptions{
		Backend:   opts.Backend,
		MaxTTL:    opts.MaxTTL,
		PausedTTL: opts.PausedTTL,
		Fault:     opts.Fault,
	})
	service.Sandboxes = sandbox.NewSandboxes(state, sandbox.SandboxDependencies{
		StoreWriteMu:           storeWriteMu,
		TenantIdempotencyLocks: tenantIdempotencyLocks,
		SandboxConfigLocks:     sandboxConfigLocks,
		Workers:                workers,
		Closing:                lifetime,
		Registry:               registry,
		SnapshotProofs:         snapshotProofs,
		Finalizer:              finalizer,
		CommandIdentity:        commandIdentity,
		AdmissionPolicy:        service.AdmissionPolicy,
		Availability:           service.Availability,
		OperationMonitor:       service.OperationMonitor,
		Activations:            service.Activations,
		WarmClaims:             service.WarmClaims,
		Provisioning:           service.Provisioning,
		DirectPolicies:         service.DirectPolicies,
		Backend:                opts.Backend,
		Guest:                  opts.Guest,
		Fault:                  opts.Fault,
	})
	service.Forks = sandbox.NewForks(state, sandbox.ForkDependencies{
		StoreWriteMu:           storeWriteMu,
		TenantIdempotencyLocks: tenantIdempotencyLocks,
		AdmissionGate:          admissionGate,
		Workers:                workers,
		Registry:               registry,
		Proofs:                 snapshotProofs,
		Finalizer:              finalizer,
		CommandIdentity:        commandIdentity,
		AdmissionPolicy:        service.AdmissionPolicy,
		Availability:           service.Availability,
		OperationMonitor:       service.OperationMonitor,
		Provisioning:           service.Provisioning,
		Captures:               service.Captures,
		VMReclamation:          service.VMReclamation,
		Lifecycle:              service.Lifecycle,
		DirectPolicies:         service.DirectPolicies,
		ChildOperations:        service.ChildOperations,
	}, sandbox.ForkOptions{
		Backend: opts.Backend,
		Guest:   opts.Guest,
		Capacity: sandbox.ProvisionCapacity{
			MaxMemoryMiB: opts.MaxMemoryMiB,
			MaxVCPUs:     opts.MaxVCPUs,
			SafetyBytes:  opts.SafetyBytes,
		},
		Fault: opts.Fault,
	})
	service.Dataplane = dataplane.NewPlane(state, dataplane.PlaneDependencies{
		RegistrationMu:        registrationMu,
		SandboxLifecycleLocks: sandboxLifecycleLocks,
		SandboxConfigLocks:    sandboxConfigLocks,
		Lifetime:              lifetime,
		Registry:              registry,
		AdmissionPolicy:       service.AdmissionPolicy,
		Sandboxes:             service.Sandboxes,
		Lifecycle:             service.Lifecycle,
		OperationMonitor:      service.OperationMonitor,
		Activations:           service.Activations,
	}, dataplane.PlaneOptions{
		Backend: opts.Backend,
		Guest:   opts.Guest,
		Epoch:   registry.Epoch(),
	})
	service.Node = node.New(state, service.Availability)
	service.CommandAdmission = sandbox.NewCommandAdmission(service.Sandboxes, service.Lifecycle, service.Supply, service.Forks, service.OperationMonitor)
	directPolicies := service.DirectPolicies
	vmReclamation := service.VMReclamation
	service.Reconcile = reconcile.New(state, reconcile.Dependencies{
		Lifetime:      lifetime,
		Workers:       workers,
		Availability:  service.Availability,
		Lifecycle:     service.Lifecycle,
		Supply:        service.Supply,
		SupplyCleanup: service.SupplyCleanup,
		Dataplane:     service.Dataplane,
		Provisioning:  service.Provisioning,
	}, []reconcile.ResumeWorkflow{
		func(id string) (bool, error) {
			return directPolicies.ResumePendingRetirement(lifetime.Context(), id)
		},
		service.Images.Resume,
		service.GC.Resume,
		service.SupplyCleanup.Resume,
		service.Forks.Resume,
		service.WarmClaims.Resume,
		service.Supply.Resume,
		service.CaptureCleanup.Resume,
		service.Lifecycle.Resume,
		service.SnapshotDeletion.Resume,
		service.CaptureDiscard.Resume,
		service.Stops.Resume,
		vmReclamation.ResumeDiscard,
		service.Captures.Resume,
		service.Activations.Resume,
		vmReclamation.ResumeRelease,
	})
	if err := service.Reconcile.ResumePending(); err != nil {
		closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		return nil, errors.Join(err, service.Close(closeCtx))
	}
	return service, nil
}

func (a *App) Close(ctx context.Context) error {
	return a.Lifetime.Close(ctx, func() {
		// Registration and the closing check share this guard. Once admission
		// closes, the snapshot includes every socket accepted before the barrier.
		a.registrationMu.Lock()
		dataConnections := a.Ephemeral.AllConnections()
		a.registrationMu.Unlock()
		for _, connection := range dataConnections {
			_ = connection.Close()
		}
	}, func() error {
		var err error
		if a.Options.Egress != nil {
			err = a.Options.Egress.Close()
		}
		a.StoreWriteMu.Lock()
		defer a.StoreWriteMu.Unlock()
		if closer, ok := a.Options.Backend.(io.Closer); ok {
			err = errors.Join(err, closer.Close())
		}
		if a.auditLog != nil {
			err = errors.Join(err, a.auditLog.Close())
		}
		return errors.Join(err, a.State.Close())
	})
}
