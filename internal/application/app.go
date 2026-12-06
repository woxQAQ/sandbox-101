package application

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/dataplane"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/gc"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/guest"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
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
	// CredentialGracePeriod protects newly created secret versions from GC before
	// they are referenced by a claim or configure. Zero defaults to 10 minutes;
	// negative values disable the grace period (intended for tests).
	CredentialGracePeriod time.Duration
	// Fault is an optional test hook that returns an injected error at a named workflow point.
	Fault func(string) error
}

// App assembles the single store, shared execution mechanisms and business
// services. Sandbox domain services are promoted from the embedded
// *sandbox.System; App owns cross-domain composition and final shutdown order.
type App struct {
	*sandbox.System

	Authentication   *auth.Authenticator
	Tenants          *tenant.Service
	Images           *image.Images
	SnapshotDeletion *machine.SnapshotDeletion
	DirectPolicies   *machine.DirectPolicies
	ChildOperations  *machine.ChildOperations
	Supply           *supply.Supply
	SupplyCleanup    *supply.Cleanup
	WarmClaims       *supply.WarmClaims
	GC               *gc.Collector
	Dataplane        *dataplane.Plane
	Connections      *dataplane.Connections
	Audit            *dataplane.AuditLog
	Node             *NodeControl
	Reconcile        *Reconciler
	OperationMonitor *workflow.Monitor
	Epoch            string
	Options          Options
	State            *store.State
	Runtime          *workflow.Runtime
	Lifetime         *workflow.Lifetime
	Workers          *workflow.Workers
}

type wiringContext struct {
	state                 *store.State
	opts                  *Options
	rt                    *workflow.Runtime
	vmGuards              machine.VMGuards
	vmExecution           machine.VMExecution
	sandboxLifecycleLocks *workflow.KeyedLocks[string]
	sandboxConfigLocks    *workflow.KeyedLocks[string]
	supplyLocks           *workflow.KeyedLocks[string]
	nodeIdemLocks         *workflow.KeyedLocks[string]
	imageArtifactsMu      *sync.Mutex
	tenantIdemLocks       *workflow.IdempotencyLocks
	snapshotProofs        machine.SnapshotProofs
	directBindings        *sandbox.DirectBindings
	poolCustody           supply.PoolCustody
	warmQueue             *supply.WarmQueue
}

// Open opens the store at opts.StateDir and runs startup reconciliation, which
// dispatches pending workflows and reconciles data-plane bindings. The caller
// must close the returned App to drain workers and release the store writer lock.
func Open(opts Options) (*App, error) {
	if err := normalizeOptions(&opts); err != nil {
		return nil, err
	}
	state, err := OpenStore(opts.StateDir, opts.Initialize)
	if err != nil {
		return nil, err
	}
	rt := workflow.NewRuntime(opts.Context, state.Database(), state.ManualRecovery(), sandbox.ProjectOperation)
	vmGuards := machine.VMGuards{
		LifecycleLocks: new(workflow.KeyedLocks[string]),
	}
	snapshotProofs := machine.NewSnapshotProofs(state.Directory(), opts.Backend)
	w := &wiringContext{
		state:    state,
		opts:     &opts,
		rt:       rt,
		vmGuards: vmGuards,
		vmExecution: machine.VMExecution{
			VMGuards:   vmGuards,
			Dispatcher: rt.Dispatcher,
		},
		sandboxLifecycleLocks: new(workflow.KeyedLocks[string]),
		sandboxConfigLocks:    new(workflow.KeyedLocks[string]),
		supplyLocks:           new(workflow.KeyedLocks[string]),
		nodeIdemLocks:         new(workflow.KeyedLocks[string]),
		imageArtifactsMu:      new(sync.Mutex),
		tenantIdemLocks:       new(workflow.IdempotencyLocks),
		snapshotProofs:        snapshotProofs,
		warmQueue:             supply.NewWarmQueue(),
	}

	app := newBaseApp(w)
	wireMachineLayer(app, w)
	if err := wireAuditAndEgress(app, w); err != nil {
		return nil, closeOnInitError(app, err)
	}
	wireSandboxAndSupplyLayer(app, w)
	app.Reconcile = newReconciler(app)
	rt.Dispatcher.Bind(app.Reconcile.route)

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

func newDaemonEpoch() string {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		panic(err)
	}
	return "daemon-" + hex.EncodeToString(entropy[:])
}

func newBaseApp(w *wiringContext) *App {
	db := w.state.Database()
	authentication := auth.NewAuthenticator(w.opts.AdminToken, tenant.NewRepository(db), sandbox.NewCapabilityLookup(db))
	return &App{
		Authentication:   authentication,
		OperationMonitor: w.rt.Monitor,
		Connections:      dataplane.NewConnections(w.rt.Lifetime, w.state.ManualRecovery()),
		Tenants: tenant.NewService(db, tenant.Dependencies{
			AdmissionGate: w.rt.AdmissionGate,
		}),
		Node: &NodeControl{
			admission: w.rt.AdmissionGate,
		},
		Epoch:    newDaemonEpoch(),
		Options:  *w.opts,
		State:    w.state,
		Runtime:  w.rt,
		Lifetime: w.rt.Lifetime,
		Workers:  w.rt.Workers,
	}
}

func wireMachineLayer(app *App, w *wiringContext) {
	app.Images = image.NewImages(w.state, image.Dependencies{
		ImageArtifactsMu:     w.imageArtifactsMu,
		NodeIdempotencyLocks: w.nodeIdemLocks,
		AdmissionGate:        w.rt.AdmissionGate,
		Dispatcher:           w.rt.Dispatcher,
	}, image.Options{
		SafetyBytes: w.opts.SafetyBytes,
		Fault:       w.opts.Fault,
	})
	app.SnapshotDeletion = machine.NewSnapshotDeletion(w.state, machine.SnapshotDeletionDependencies{
		Proofs:        w.snapshotProofs,
		Lifetime:      w.rt.Lifetime,
		Dispatcher:    w.rt.Dispatcher,
		ExternalUsers: supply.PoolSnapshotUsers,
	}, machine.SnapshotDeletionOptions{
		Fault: w.opts.Fault,
	})
	app.DirectPolicies = machine.NewDirectPolicies(w.state, machine.DirectPoliciesDependencies{
		SandboxConfigLocks: w.sandboxConfigLocks,
		Snapshots:          w.snapshotProofs,
		Backend:            w.opts.Backend,
	}, machine.DirectPoliciesOptions{
		Fault: w.opts.Fault,
	})
	w.directBindings = sandbox.NewDirectBindings(w.state.Database(), app.DirectPolicies)
	app.ChildOperations = machine.NewChildOperations(w.rt.Lifetime.Context(), w.state)
}

func wireAuditAndEgress(app *App, w *wiringContext) error {
	auditLog, err := dataplane.OpenAuditLog(filepath.Join(w.state.Directory(), "audit"), w.opts.AuditMaxBytes, w.rt.Lifetime, w.state.ManualRecovery())
	if err != nil {
		return err
	}
	proxySockets := dataplane.NewProxySockets(w.rt.Lifetime.Context(), w.state, w.opts.Backend)
	app.Audit = auditLog
	if w.opts.EgressFactory != nil {
		app.Options.Egress, app.Options.CAPEM, err = w.opts.EgressFactory(EgressCallbacks{
			Audit:              auditLog.Record,
			PrepareProxySocket: proxySockets.PrepareProxySocket,
			RecoverStaleSocket: proxySockets.RecoverStaleSocket,
			BindVerifiedDirect: w.directBindings.BindVerifiedDirect,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func wireSandboxAndSupplyLayer(app *App, w *wiringContext) {
	sys := sandbox.NewSystem(w.state, sandbox.SystemDependencies{
		Backend:                w.opts.Backend,
		Guest:                  w.opts.Guest,
		Egress:                 app.Options.Egress,
		Runtime:                w.rt,
		VMExecution:            w.vmExecution,
		SandboxLifecycleLocks:  w.sandboxLifecycleLocks,
		SandboxConfigLocks:     w.sandboxConfigLocks,
		TenantIdempotencyLocks: w.tenantIdemLocks,
		Connections:            app.Connections,
		Authentication:         app.Authentication,
		SnapshotProofs:         w.snapshotProofs,
		DirectPolicies:         app.DirectPolicies,
		DirectBindings:         w.directBindings,
		ChildOperations:        app.ChildOperations,
		WarmCustody:            w.poolCustody,
	}, sandbox.SystemConfig{
		CAPEM: app.Options.CAPEM,
		Epoch: app.Epoch,
		Capacity: sandbox.ProvisionCapacity{
			MaxMemoryMiB: w.opts.MaxMemoryMiB,
			MaxVCPUs:     w.opts.MaxVCPUs,
			SafetyBytes:  w.opts.SafetyBytes,
		},
		MaxTTL:    w.opts.MaxTTL,
		PausedTTL: w.opts.PausedTTL,
		Fault:     w.opts.Fault,
	})
	app.System = sys
	resourceProofs := sys.ResourceProofs()
	app.Supply = supply.NewSupply(w.state, supply.Dependencies{
		Backend:                w.opts.Backend,
		Guest:                  w.opts.Guest,
		VMGuards:               w.vmGuards,
		SupplyLocks:            w.supplyLocks,
		WarmQueue:              w.warmQueue,
		TenantIdempotencyLocks: w.tenantIdemLocks,
		AdmissionGate:          w.rt.AdmissionGate,
		Dispatcher:             w.rt.Dispatcher,
		Proofs:                 resourceProofs,
		Finalizer:              w.rt.Finalizer,
		Commands:               w.rt.RetryIdentity,
		Provisioning:           app.Provisioning,
		Captures:               app.Captures,
		VMReclamation:          app.VMReclamation,
		DirectPolicies:         app.DirectPolicies,
		ChildOperations:        app.ChildOperations,
	}, supply.Options{
		WarmTargets: w.opts.WarmTargets,
		Fault:       w.opts.Fault,
	})
	app.SupplyCleanup = supply.NewCleanup(w.state, supply.CleanupDependencies{
		SupplyLocks:          w.supplyLocks,
		NodeIdempotencyLocks: w.nodeIdemLocks,
		AdmissionGate:        w.rt.AdmissionGate,
		Dispatcher:           w.rt.Dispatcher,
		Proofs:               resourceProofs,
		Stops:                app.Stops,
		Captures:             app.CaptureDiscard,
		VMReclamation:        app.VMReclamation,
		WarmQueue:            w.warmQueue,
	}, supply.CleanupOptions{
		Fault: w.opts.Fault,
	})
	app.WarmClaims = supply.NewWarmClaims(w.state, supply.WarmClaimDependencies{
		Shared:        sys.Shared(),
		Proofs:        resourceProofs,
		Activations:   app.Activations,
		Provisioning:  app.Provisioning,
		VMReclamation: app.VMReclamation,
		WarmQueue:     w.warmQueue,
	}, supply.WarmClaimOptions{
		Fault: w.opts.Fault,
	})
	sys.AttachSupply(app.WarmClaims, app.Supply)
	app.GC = gc.NewCollector(w.state, gc.CollectorDependencies{
		ImageArtifactsMu:     w.imageArtifactsMu,
		NodeIdempotencyLocks: w.nodeIdemLocks,
		AdmissionGate:        w.rt.AdmissionGate,
		Dispatcher:           w.rt.Dispatcher,
		Proofs:               w.snapshotProofs,
		OperationMonitor:     app.OperationMonitor,
		Images:               app.Images,
		Supply:               app.SupplyCleanup,
		Snapshots:            app.SnapshotDeletion,
		Raw:                  app.CaptureCleanup,
	}, gc.CollectorOptions{
		WarmTargets:           w.opts.WarmTargets,
		CredentialGracePeriod: w.opts.CredentialGracePeriod,
		Fault:                 w.opts.Fault,
	})
	app.Dataplane = dataplane.NewPlane(w.state, dataplane.PlaneDependencies{
		Backend:               w.opts.Backend,
		Guest:                 w.opts.Guest,
		SandboxLifecycleLocks: w.sandboxLifecycleLocks,
		SandboxConfigLocks:    w.sandboxConfigLocks,
		Lifetime:              w.rt.Lifetime,
		Connections:           app.Connections,
		Sandboxes:             app.Sandboxes,
		Lifecycle:             app.Lifecycle,
		OperationMonitor:      app.OperationMonitor,
		Activations:           app.Activations,
	}, dataplane.PlaneOptions{
		Epoch: app.Epoch,
	})
}

func closeOnInitError(app *App, err error) error {
	closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	return errors.Join(err, app.Close(closeCtx))
}

func (a *App) Close(ctx context.Context) error {
	return a.Lifetime.Close(ctx, func() {
		a.Connections.CloseAll()
	}, func() error {
		var err error
		if a.Options.Egress != nil {
			err = a.Options.Egress.Close()
		}
		if closer, ok := a.Options.Backend.(io.Closer); ok {
			err = errors.Join(err, closer.Close())
		}
		if a.Audit != nil {
			err = errors.Join(err, a.Audit.Close())
		}
		return errors.Join(err, a.State.Close())
	})
}
