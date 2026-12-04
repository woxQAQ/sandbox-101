package application

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/woxQAQ/haven/audit"
	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/dataplane"
	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/gc"
	"github.com/woxQAQ/haven/guest"
	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/publication"
	"github.com/woxQAQ/haven/internal/reconcile"
	loomtypes "github.com/woxQAQ/haven/loom/types"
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
	// StateDir is the private directory holding the database and managed resources.
	StateDir string
	// Initialize creates a new store in a missing or empty StateDir.
	// When false, Open requires an existing store.
	Initialize bool
	// Backend is the required runtime for host-side VM and resource operations.
	Backend loomtypes.Backend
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
	Availability     *atomic.Bool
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
	Node             *node.Service
	CommandAdmission *sandbox.CommandAdmission
	Reconcile        *reconcile.Coordinator
	WarmClaims       *sandbox.WarmClaims
	ChildOperations  *machine.ChildOperations
	CommandIdentity  *operation.RetryIdentity
	AdmissionPolicy  *sandbox.AdmissionPolicy
	Activations      *sandbox.Activations
	Images           *image.Images
	CaptureCleanup   *machine.CaptureCleanup
	Ephemeral        *ephemeral.Registry
	Options          Options
	State            *store.State
	Runtime          *execution.Runtime
	Lifetime         *execution.Lifetime
	StoreWriteMu     *sync.Mutex
	Workers          *execution.Workers

	auditLog *audit.Writer
}

type wiringContext struct {
	state           *store.State
	opts            *Options
	rt              *execution.Runtime
	finalizer       *operation.Finalizer
	vmGuards        machine.VMGuards
	vmExecution     machine.VMExecution
	tenantIdemLocks *operation.IdempotencyLocks
	snapshotProofs  machine.SnapshotProofs
	resourceProofs  machine.ResourceProofs
	collaborator    machine.SandboxCollaborator
	usage           machine.SupplyUsage
	warmQueue       *supply.WarmQueue
}

// Open opens the store at opts.StateDir and runs startup reconciliation, which
// dispatches pending workflows and reconciles data-plane bindings. The caller
// must close the returned App to drain workers and release the store writer lock.
func Open(opts Options) (*App, error) {
	if err := normalizeOptions(&opts); err != nil {
		return nil, err
	}
	state, err := openStore(opts.StateDir, opts.Initialize)
	if err != nil {
		return nil, err
	}
	rt := execution.NewRuntime(opts.Context, state.ManualRecovery())
	vmGuards := machine.VMGuards{
		StoreWriteMu:   rt.StoreWriteMu,
		LifecycleLocks: rt.VMLifecycleLocks,
	}
	snapshotProofs := machine.NewSnapshotProofs(state.Directory(), opts.Backend)
	collaborator := sandbox.Collaborator()
	w := &wiringContext{
		state:           state,
		opts:            &opts,
		rt:              rt,
		finalizer:       operation.NewFinalizer(publication.Project),
		vmGuards:        vmGuards,
		vmExecution:     machine.VMExecution{VMGuards: vmGuards, Workers: rt.Workers},
		tenantIdemLocks: new(operation.IdempotencyLocks),
		snapshotProofs:  snapshotProofs,
		resourceProofs:  machine.NewResourceProofs(snapshotProofs, collaborator),
		collaborator:    collaborator,
		usage:           supply.Usage(),
		warmQueue:       supply.NewWarmQueue(),
	}

	app := newBaseApp(w)
	wireMachineLayer(app, w)
	if err := wireAuditAndEgress(app, w); err != nil {
		return nil, closeOnInitError(app, err)
	}
	wireSandboxLayer(app, w)
	app.Reconcile = reconcile.New(state, reconcile.Dependencies{
		Lifetime:      rt.Lifetime,
		Workers:       rt.Workers,
		Availability:  app.Availability,
		Lifecycle:     app.Lifecycle,
		Supply:        app.Supply,
		SupplyCleanup: app.SupplyCleanup,
		Dataplane:     app.Dataplane,
		Provisioning:  app.Provisioning,
	}, buildReconcileRouter(app, rt.Lifetime.Context()))

	if err := app.Reconcile.ResumePending(); err != nil {
		return nil, closeOnInitError(app, err)
	}
	return app, nil
}

func normalizeOptions(opts *Options) error {
	if opts.Backend == nil || opts.MaxMemoryMiB <= 0 || opts.MaxVCPUs <= 0 || opts.SafetyBytes < 0 {
		return fmt.Errorf("%w: runtime and positive host budgets are required", errs.ErrInvalid)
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
	if opts.AuditMaxBytes <= 0 {
		opts.AuditMaxBytes = 16 << 20
	}
	if err := supply.ValidateWarmTargets(opts.WarmTargets, opts.MaxWarm); err != nil {
		return fmt.Errorf("%w: %s", errs.ErrInvalid, err)
	}
	if opts.Egress != nil && opts.EgressFactory != nil {
		return fmt.Errorf("%w: egress and egress factory are mutually exclusive", errs.ErrInvalid)
	}
	return nil
}

func newBaseApp(w *wiringContext) *App {
	db := w.state.Database()
	authentication := authorization.NewAuthentication(w.opts.AdminToken, authorization.New(db), sandbox.NewCapabilityLookup(db))
	operations := operation.NewMonitor(db, w.rt.Workers)
	registry := ephemeral.New()
	return &App{
		Authentication:   authentication,
		Availability:     new(atomic.Bool),
		CommandIdentity:  operation.NewRetryIdentity(operation.New(db), operations),
		AdmissionPolicy:  sandbox.NewAdmissionPolicy(w.opts.MaxTTL, registry, w.state.Credentials()),
		Catalog:          sandbox.NewCatalog(db),
		OperationMonitor: operations,
		OperationViews:   sandbox.NewOperationViews(db, operations, authentication, w.state.Credentials()),
		Tenants: authorization.NewTenants(authorization.New(db), authorization.TenantDependencies{
			StoreWriteMu:   w.rt.StoreWriteMu,
			Lifetime:       w.rt.Lifetime,
			ManualRecovery: w.state.ManualRecovery(),
		}),
		Ephemeral:    registry,
		Options:      *w.opts,
		State:        w.state,
		Runtime:      w.rt,
		Lifetime:     w.rt.Lifetime,
		StoreWriteMu: w.rt.StoreWriteMu,
		Workers:      w.rt.Workers,
	}
}

func wireMachineLayer(app *App, w *wiringContext) {
	app.Images = image.NewImages(w.state, image.ImageDependencies{
		StoreWriteMu:         w.rt.StoreWriteMu,
		ImageArtifactsMu:     w.rt.ImageArtifactsMu,
		NodeIdempotencyLocks: w.rt.NodeIdempotencyLocks,
		AdmissionGate:        w.rt.AdmissionGate,
		Workers:              w.rt.Workers,
	}, image.ImageOptions{
		SafetyBytes: w.opts.SafetyBytes,
		Fault:       w.opts.Fault,
	})
	app.SnapshotDeletion = machine.NewSnapshotDeletion(w.state, machine.SnapshotDeletionDependencies{
		Proofs:       w.snapshotProofs,
		StoreWriteMu: w.rt.StoreWriteMu,
		Lifetime:     w.rt.Lifetime,
		Workers:      w.rt.Workers,
		Usage:        w.usage,
	}, w.opts.Fault)
	app.CaptureCleanup = machine.NewCaptureCleanup(w.state, machine.CaptureCleanupDependencies{
		VMExecution:   w.vmExecution,
		AdmissionGate: w.rt.AdmissionGate,
		Inspector:     w.opts.Backend,
		Collaborator:  w.collaborator,
	}, w.opts.Fault)
	app.CaptureDiscard = machine.NewCaptureDiscard(w.state, machine.CaptureDiscardDependencies{
		VMExecution:  w.vmExecution,
		Lifetime:     w.rt.Lifetime,
		Proofs:       w.resourceProofs,
		Inspector:    w.opts.Backend,
		Collaborator: w.collaborator,
	}, w.opts.Fault)
	app.Captures = machine.NewCaptures(w.state, machine.CapturesDependencies{
		VMExecution:  w.vmExecution,
		Lifetime:     w.rt.Lifetime,
		Backend:      w.opts.Backend,
		Collaborator: w.collaborator,
	}, machine.CapturesOptions{
		SafetyBytes: w.opts.SafetyBytes,
		Fault:       w.opts.Fault,
	})
	app.Stops = machine.NewVMStops(w.state, machine.VMStopsDependencies{
		VMExecution:  w.vmExecution,
		Lifetime:     w.rt.Lifetime,
		Proofs:       w.resourceProofs,
		Backend:      w.opts.Backend,
		Collaborator: w.collaborator,
	}, w.opts.Fault)
	app.DirectPolicies = machine.NewDirectPolicies(w.state, machine.DirectPoliciesDependencies{
		StoreWriteMu:       w.rt.StoreWriteMu,
		SandboxConfigLocks: w.rt.SandboxConfigLocks,
		Proofs:             w.resourceProofs,
		Backend:            w.opts.Backend,
	}, w.opts.Fault)
	app.DirectBindings = sandbox.NewDirectBindings(w.state.Database(), app.DirectPolicies)
	app.VMReclamation = machine.NewVMReclamation(w.state, machine.VMReclamationDependencies{
		VMExecution:  w.vmExecution,
		Lifetime:     w.rt.Lifetime,
		Proofs:       w.resourceProofs,
		Backend:      w.opts.Backend,
		Finalizer:    w.finalizer,
		Collaborator: w.collaborator,
		Usage:        w.usage,
	}, w.opts.Fault)
	app.SupplyCleanup = supply.NewSupplyCleanup(w.state, supply.SupplyCleanupDependencies{
		StoreWriteMu:         w.rt.StoreWriteMu,
		SupplyLocks:          w.rt.SupplyLocks,
		NodeIdempotencyLocks: w.rt.NodeIdempotencyLocks,
		AdmissionGate:        w.rt.AdmissionGate,
		Workers:              w.rt.Workers,
		Proofs:               w.resourceProofs,
		Stops:                app.Stops,
		Captures:             app.CaptureDiscard,
		VMReclamation:        app.VMReclamation,
		WarmQueue:            w.warmQueue,
		Collaborator:         w.collaborator,
	}, w.opts.Fault)
	app.GC = gc.NewCollector(w.state, gc.CollectorDependencies{
		StoreWriteMu:         w.rt.StoreWriteMu,
		ImageArtifactsMu:     w.rt.ImageArtifactsMu,
		NodeIdempotencyLocks: w.rt.NodeIdempotencyLocks,
		AdmissionGate:        w.rt.AdmissionGate,
		Workers:              w.rt.Workers,
		Proofs:               w.snapshotProofs,
		OperationMonitor:     app.OperationMonitor,
		Images:               app.Images,
		Supply:               app.SupplyCleanup,
		Snapshots:            app.SnapshotDeletion,
		Raw:                  app.CaptureCleanup,
		WarmTargets:          w.opts.WarmTargets,
	}, w.opts.Fault)
	app.ChildOperations = machine.NewChildOperations(w.state, w.rt.StoreWriteMu, w.rt.Lifetime.Context())
}

func wireAuditAndEgress(app *App, w *wiringContext) error {
	auditLog, err := audit.Open(filepath.Join(w.state.Directory(), "audit"), w.opts.AuditMaxBytes)
	if err != nil {
		return err
	}
	audits := dataplane.NewAudits(auditLog, w.rt.StoreWriteMu, w.rt.Lifetime, w.state.ManualRecovery())
	proxySockets := dataplane.NewProxySockets(w.state, w.rt.Lifetime.Context(), w.opts.Backend)
	app.Audits = audits
	app.ProxySockets = proxySockets
	app.auditLog = auditLog
	if w.opts.EgressFactory != nil {
		app.Options.Egress, app.Options.CAPEM, err = w.opts.EgressFactory(EgressCallbacks{
			Audit:              audits.Audit,
			PrepareProxySocket: proxySockets.PrepareProxySocket,
			RecoverStaleSocket: proxySockets.RecoverStaleSocket,
			BindVerifiedDirect: app.DirectBindings.BindVerifiedDirect,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func wireSandboxLayer(app *App, w *wiringContext) {
	shared := sandbox.Shared{
		Runtime:                w.rt,
		TenantIdempotencyLocks: w.tenantIdemLocks,
		Registry:               app.Ephemeral,
		Finalizer:              w.finalizer,
		CommandIdentity:        app.CommandIdentity,
		AdmissionPolicy:        app.AdmissionPolicy,
		Availability:           app.Availability,
		OperationMonitor:       app.OperationMonitor,
		DirectPolicies:         app.DirectPolicies,
		ChildOperations:        app.ChildOperations,
	}
	capacity := sandbox.ProvisionCapacity{
		MaxMemoryMiB: w.opts.MaxMemoryMiB,
		MaxVCPUs:     w.opts.MaxVCPUs,
		SafetyBytes:  w.opts.SafetyBytes,
	}
	app.Activations = sandbox.NewActivations(w.state, sandbox.ActivationDependencies{
		VMGuards:           w.vmGuards,
		SandboxConfigLocks: w.rt.SandboxConfigLocks,
		Lifetime:           w.rt.Lifetime,
		Registry:           app.Ephemeral,
		Proofs:             w.resourceProofs,
		Finalizer:          w.finalizer,
	}, sandbox.ActivationOptions{
		Backend: w.opts.Backend,
		Guest:   w.opts.Guest,
		Egress:  app.Options.Egress,
		CAPEM:   app.Options.CAPEM,
		Epoch:   app.Ephemeral.Epoch(),
		Fault:   w.opts.Fault,
	})
	app.Provisioning = sandbox.NewProvisioner(w.state, sandbox.ProvisionDependencies{
		VMGuards:       w.vmGuards,
		Lifetime:       w.rt.Lifetime,
		AdmissionGate:  w.rt.AdmissionGate,
		Workers:        w.rt.Workers,
		Registry:       app.Ephemeral,
		Proofs:         w.resourceProofs,
		Activations:    app.Activations,
		DirectPolicies: app.DirectPolicies,
		Finalizer:      w.finalizer,
	}, sandbox.ProvisionOptions{
		Backend:  w.opts.Backend,
		Capacity: capacity,
		Fault:    w.opts.Fault,
	})
	app.Supply = supply.NewSupply(w.state, supply.SupplyDependencies{
		VMGuards:               w.vmGuards,
		SupplyLocks:            w.rt.SupplyLocks,
		WarmQueue:              w.warmQueue,
		TenantIdempotencyLocks: w.tenantIdemLocks,
		AdmissionGate:          w.rt.AdmissionGate,
		Workers:                w.rt.Workers,
		Proofs:                 w.resourceProofs,
		Finalizer:              w.finalizer,
		Commands:               app.CommandIdentity,
		Collaborator:           w.collaborator,
		Availability:           app.Availability,
		Provisioning: supply.BareProvisioner{
			AdmitBare: app.Provisioning.AdmitBare,
			Resume:    app.Provisioning.Resume,
		},
		Captures:        app.Captures,
		VMReclamation:   app.VMReclamation,
		DirectPolicies:  app.DirectPolicies,
		ChildOperations: app.ChildOperations,
	}, supply.SupplyOptions{
		Backend:     w.opts.Backend,
		Guest:       w.opts.Guest,
		MaxWarm:     w.opts.MaxWarm,
		WarmTargets: w.opts.WarmTargets,
		Fault:       w.opts.Fault,
	})
	app.WarmClaims = sandbox.NewWarmClaims(w.state, sandbox.WarmClaimDependencies{
		Shared:        shared,
		Proofs:        w.resourceProofs,
		Activations:   app.Activations,
		Provisioning:  app.Provisioning,
		VMReclamation: app.VMReclamation,
		WarmQueue:     w.warmQueue,
	}, w.opts.Fault)
	app.Lifecycle = sandbox.NewLifecycle(w.state, sandbox.LifecycleDependencies{
		Shared:         shared,
		Proofs:         w.resourceProofs,
		Activations:    app.Activations,
		WarmClaims:     app.WarmClaims,
		Provisioning:   app.Provisioning,
		Captures:       app.Captures,
		Stops:          app.Stops,
		VMReclamation:  app.VMReclamation,
		CaptureDiscard: app.CaptureDiscard,
		CaptureCleanup: app.CaptureCleanup,
	}, sandbox.LifecycleOptions{
		Backend:   w.opts.Backend,
		MaxTTL:    w.opts.MaxTTL,
		PausedTTL: w.opts.PausedTTL,
		Fault:     w.opts.Fault,
	})
	app.Sandboxes = sandbox.NewSandboxes(w.state, sandbox.SandboxDependencies{
		Shared:         shared,
		Backend:        w.opts.Backend,
		Guest:          w.opts.Guest,
		Fault:          w.opts.Fault,
		SnapshotProofs: w.snapshotProofs,
		Activations:    app.Activations,
		WarmClaims:     app.WarmClaims,
		Provisioning:   app.Provisioning,
	})
	app.Forks = sandbox.NewForks(w.state, sandbox.ForkDependencies{
		Shared:        shared,
		Proofs:        w.snapshotProofs,
		Provisioning:  app.Provisioning,
		Captures:      app.Captures,
		VMReclamation: app.VMReclamation,
		Lifecycle:     app.Lifecycle,
	}, sandbox.ForkOptions{
		Backend:  w.opts.Backend,
		Guest:    w.opts.Guest,
		Capacity: capacity,
		Fault:    w.opts.Fault,
	})
	app.Dataplane = dataplane.NewPlane(w.state, dataplane.PlaneDependencies{
		RegistrationMu:        w.rt.RegistrationMu,
		SandboxLifecycleLocks: w.rt.SandboxLifecycleLocks,
		SandboxConfigLocks:    w.rt.SandboxConfigLocks,
		Lifetime:              w.rt.Lifetime,
		Registry:              app.Ephemeral,
		AdmissionPolicy:       app.AdmissionPolicy,
		Sandboxes:             app.Sandboxes,
		Lifecycle:             app.Lifecycle,
		OperationMonitor:      app.OperationMonitor,
		Activations:           app.Activations,
	}, dataplane.PlaneOptions{
		Backend: w.opts.Backend,
		Guest:   w.opts.Guest,
		Epoch:   app.Ephemeral.Epoch(),
	})
	app.Node = node.New(w.state, app.Availability)
	app.CommandAdmission = sandbox.NewCommandAdmission(app.Sandboxes, app.Lifecycle, app.Supply, app.Forks, app.OperationMonitor)
}

func buildReconcileRouter(app *App, ctx context.Context) reconcile.Router {
	directPolicies := app.DirectPolicies
	return reconcile.Router{
		DirectRetirement: func(id string) (bool, error) {
			return directPolicies.ResumePendingRetirement(ctx, id)
		},
		ByStepKey: map[string]reconcile.ResumeWorkflow{
			"image_import":    app.Images.Resume,
			"image_cleanup":   app.Images.Resume,
			"gc":              app.GC.Resume,
			"supply_cleanup":  app.SupplyCleanup.Resume,
			"fork_group":      app.Forks.Resume,
			"warm_claim":      app.WarmClaims.Resume,
			"supply":          app.Supply.Resume,
			"capture_cleanup": app.CaptureCleanup.Resume,
			"lifecycle":       app.Lifecycle.Resume,
			"snapshot_delete": app.SnapshotDeletion.Resume,
			"capture_discard": app.CaptureDiscard.Resume,
			"stop":            app.Stops.Resume,
			"discard":         app.VMReclamation.ResumeDiscard,
			"capture":         app.Captures.Resume,
		},
		Release:    app.VMReclamation.ResumeRelease,
		Activation: app.Activations.Resume,
	}
}

func closeOnInitError(app *App, err error) error {
	closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	return errors.Join(err, app.Close(closeCtx))
}

func (a *App) Close(ctx context.Context) error {
	return a.Lifetime.Close(ctx, func() {
		// Registration and the closing check share this guard. Once admission
		// closes, the snapshot includes every socket accepted before the barrier.
		a.Runtime.RegistrationMu.Lock()
		dataConnections := a.Ephemeral.AllConnections()
		a.Runtime.RegistrationMu.Unlock()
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
