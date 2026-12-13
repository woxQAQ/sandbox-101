package application

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/gc"
	"github.com/woxQAQ/silo/internal/host/guest"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/registry"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// Egress is the portal lifecycle supplied by application construction.
type Egress interface {
	// Bind activates the egress policy and in-memory credentials for the given target.
	Bind(ctx context.Context, target egress.BindingTarget, policy types.Policy, secrets map[string]egress.Secret) error
	// Binding returns the currently active egress binding metadata for sandboxID, if any.
	Binding(sandboxID string) (egress.Binding, bool)
	// Revoke retires the sandbox's active egress binding.
	Revoke(sandboxID string) error
	// Close shuts down active portals and releases their host resources.
	Close() error
}

// Domain errors describing daemon startup and PKI configuration boundaries.
var (
	ErrInvalid      = errors.New("invalid application configuration")
	ErrIncompatible = errors.New("incompatible application configuration")
)

// Options requires an explicit host-effects implementation. The daemon
// command supplies host/ch; fixtures inject their own owned runtime state.
type Options struct {
	// Context is the parent context for application workers. Nil uses context.Background().
	Context context.Context
	// StateDir is the private directory holding silo.db, writer.lock, credentials, and audit logs.
	StateDir string
	// DataDir is the private directory holding images, VMs, and snapshots.
	DataDir string
	// Initialize creates a new store in a missing or empty StateDir.
	// When false, Open requires an existing store.
	Initialize bool
	// Backend is the required runtime for host-side VM and resource operations.
	Backend hosttypes.Backend
	// MaxMemoryMiB caps total VM memory reservations on this node and must be positive.
	MaxMemoryMiB int64
	// MaxVCPUs caps total vCPU reservations on this node and must be positive.
	MaxVCPUs int
	// SafetyBytes is the minimum free disk space to preserve when admitting
	// storage reservations. It must be nonnegative.
	SafetyBytes int64
	// Guest provides the guest-agent RPCs for activation, template preparation, and workload access.
	Guest guest.Agent
	// Egress supplies an existing egress manager (such as a test double) that App.Close will close.
	// Mutually exclusive with EnableEgress and ConfigureEgress.
	Egress Egress
	// EnableEgress constructs the real host egress manager with Silo's owned
	// audit, PKI, and proxy-socket callbacks before startup reconciliation.
	EnableEgress bool
	// ConfigureEgress optionally adjusts the real egress manager options after
	// Silo populates its default callbacks and signing authority. Requires EnableEgress.
	ConfigureEgress func(*egress.Options)
	// EgressPKI optionally supplies an external offline Root CA + node Intermediate CA.
	// When empty, Silo persists a managed Root + Intermediate CA in <StateDir>/credentials/pki/.
	EgressPKI EgressPKIOptions
	// AdminToken is the bearer token for root API access. An empty value disables this authentication path.
	AdminToken string
	// CAPEM is the egress CA certificate sent to guests during activation.
	// EnableEgress supplies this value from the constructed egress manager.
	CAPEM string
	// MaxTTL caps a running sandbox lease. Nonpositive values default to one hour.
	MaxTTL time.Duration
	// PausedTTL sets the initial paused lease and caps each renewal. Nonpositive values default to 24 hours.
	PausedTTL time.Duration
	// Interval records the configured maintenance cadence. Open defaults it to one second when nonpositive.
	Interval time.Duration
	// MaxWarm caps each configured warm-pool target. Nonpositive values default to 32.
	MaxWarm int
	// ForkConcurrency bounds node-wide concurrent branch startups/activations across Fork calls.
	// Nonpositive values adapt to host CPU count (clamped to 4..32).
	ForkConcurrency int
	// WarmTargets is the deployment's desired unclaimed warm supply, keyed by
	// VM shape and published snapshot.
	WarmTargets []sandbox.WarmTarget
	// AuditMaxBytes caps one egress audit segment before rotation. Zero selects
	// dataplane.DefaultAuditMaxBytes (16 MiB).
	AuditMaxBytes int64
	// AuditMaxArchives caps rotated egress audit archives retained on disk.
	// Zero selects dataplane.DefaultAuditMaxArchives (16).
	AuditMaxArchives int
	// AuditMaxAge optionally prunes rotated egress audit archives older than this
	// duration while keeping at least the newest archive. Zero disables age-based
	// pruning (count-bounded only).
	AuditMaxAge time.Duration
	// CredentialGracePeriod protects newly created secret versions from GC before
	// they are referenced by a claim or configure. Zero defaults to 10 minutes;
	// negative values disable the grace period (intended for tests).
	CredentialGracePeriod time.Duration
	// Fault is an optional test hook that returns an injected error at a named point.
	Fault func(string) error
}

// App assembles the single SQLite store, shared coordination primitives,
// domain services, dataplane, GC collector, and startup/periodic reconciler.
type App struct {
	Authentication *auth.Authenticator
	Tenants        *tenant.Service
	Images         *image.Service
	Sandbox        *sandbox.Service
	Catalog        *sandbox.Catalog
	Credentials    *sandbox.Credentials
	GC             *gc.Collector
	Dataplane      *dataplane.Plane
	Connections    *dataplane.Connections
	Audit          *dataplane.AuditLog
	Node           *NodeControl
	Reconcile      *Reconciler
	Epoch          string
	Options        Options
	State          *store.State
	Lifetime       *syncutil.Lifetime
	AdmissionGate  *syncutil.AdmissionGate
}

type appLocks struct {
	lifecycle *syncutil.KeyedLocks[string]
	config    *syncutil.KeyedLocks[string]
	vm        *syncutil.KeyedLocks[string]
	idem      *syncutil.ScopedLocks
}

func newAppLocks() appLocks {
	return appLocks{
		lifecycle: new(syncutil.KeyedLocks[string]),
		config:    new(syncutil.KeyedLocks[string]),
		vm:        new(syncutil.KeyedLocks[string]),
		idem:      new(syncutil.ScopedLocks),
	}
}

// Open opens the store at opts.StateDir, wires all domain services, and runs
// single-pass startup reconciliation before returning. The caller must close
// the returned App to drain connections and release the store writer lock.
func Open(opts Options) (*App, error) {
	if err := normalizeOptions(&opts); err != nil {
		return nil, err
	}
	state, err := store.OpenWithDataDir(opts.StateDir, opts.DataDir, opts.Initialize)
	if err != nil {
		return nil, err
	}
	app := newBaseApp(opts, state)
	if err := initAuditAndEgress(app); err != nil {
		return nil, closeOnInitError(app, err)
	}
	locks := newAppLocks()
	app.Sandbox = newSandboxService(app, locks)
	app.Catalog = app.Sandbox.Catalog()
	app.GC = gc.NewCollector(state, gc.CollectorDependencies{
		AdmissionGate: app.AdmissionGate,
		Lifetime:      app.Lifetime,
		Sandbox:       app.Sandbox,
		Images:        app.Images,
	}, gc.CollectorOptions{
		CredentialGracePeriod: opts.CredentialGracePeriod,
	})
	if err := initDataplane(app, locks); err != nil {
		return nil, closeOnInitError(app, err)
	}
	app.Reconcile = newReconciler(app)
	if err := app.Reconcile.Startup(app.Lifetime.Context()); err != nil {
		return nil, closeOnInitError(app, err)
	}
	return app, nil
}

func newBaseApp(opts Options, state *store.State) *App {
	lifetime := syncutil.NewLifetime(opts.Context)
	admissionGate := syncutil.NewAdmissionGate(lifetime)
	handle := state.Handle()
	db := state.Database()
	reg := registry.NewClient(registry.Options{})
	return &App{
		Authentication: auth.NewAuthenticator(opts.AdminToken, tenant.NewRepository(db), sandbox.NewCapabilityLookup(db)),
		Tenants: tenant.NewService(db, tenant.Dependencies{
			AdmissionGate: admissionGate,
		}),
		Images: image.NewService(handle, image.Dependencies{
			Lifetime:      lifetime,
			AdmissionGate: admissionGate,
			HostDiskUsage: func(ctx context.Context, db store.DBTX) (int64, error) {
				usage, err := sandbox.HostUsage(ctx, db)
				return usage.Bytes, err
			},
			OpenRegistry: func(name string) (image.RemoteRepository, error) {
				return reg.Open(name)
			},
		}, image.Options{
			SafetyBytes: opts.SafetyBytes,
		}),
		Credentials: sandbox.NewCredentials(handle.Credentials, admissionGate, lifetime, sandbox.DefaultMaxTenantCredentialVersions),
		Connections: dataplane.NewConnections(lifetime),
		Node: &NodeControl{
			admission: admissionGate,
			db:        db,
		},
		Epoch:         newDaemonEpoch(),
		Options:       opts,
		State:         state,
		Lifetime:      lifetime,
		AdmissionGate: admissionGate,
	}
}

func initAuditAndEgress(app *App) error {
	opts := app.Options
	auditLog, err := dataplane.OpenAuditLog(filepath.Join(app.State.Directory(), "audit"), dataplane.AuditOptions{
		MaxBytes:    opts.AuditMaxBytes,
		MaxArchives: opts.AuditMaxArchives,
		MaxAge:      opts.AuditMaxAge,
	}, app.Lifetime)
	if err != nil {
		return err
	}
	app.Audit = auditLog
	if !opts.EnableEgress {
		return nil
	}
	authority, err := ensureEgressAuthority(app.State.Credentials(), opts.EgressPKI, time.Now())
	if err != nil {
		return err
	}
	proxySockets := sandbox.NewProxySockets(app.Lifetime.Context(), app.State, opts.Backend)
	egOpts := egress.Options{
		Authority: authority,
		PrepareSocket: func(binding egress.Binding, path string, info os.FileInfo) error {
			prepareCtx, stop := context.WithTimeout(app.Lifetime.Context(), 3*time.Second)
			defer stop()
			return proxySockets.PrepareProxySocket(prepareCtx, binding, path, info)
		},
		RecoverStaleSocket: proxySockets.RecoverStaleSocket,
		AuditRecord:        auditLog.Record,
	}
	if opts.ConfigureEgress != nil {
		opts.ConfigureEgress(&egOpts)
	}
	manager, err := egress.New(egOpts)
	if err != nil {
		return err
	}
	app.Options.Egress = manager
	app.Options.CAPEM = string(manager.CACertPEM())
	return nil
}

func newSandboxService(app *App, locks appLocks) *sandbox.Service {
	opts := app.Options
	return sandbox.NewService(app.State.Handle(), sandbox.Dependencies{
		Images:         app.Images,
		Backend:        opts.Backend,
		Guest:          opts.Guest,
		Egress:         opts.Egress,
		Connections:    app.Connections,
		AdmissionGate:  app.AdmissionGate,
		Lifetime:       app.Lifetime,
		LifecycleLocks: locks.lifecycle,
		ConfigLocks:    locks.config,
		VMLocks:        locks.vm,
		IdemLocks:      locks.idem,
	}, sandbox.Options{
		CAPEM: opts.CAPEM,
		Epoch: app.Epoch,
		Capacity: sandbox.ProvisionCapacity{
			MaxMemoryMiB: opts.MaxMemoryMiB,
			MaxVCPUs:     opts.MaxVCPUs,
			SafetyBytes:  opts.SafetyBytes,
		},
		MaxTTL:          opts.MaxTTL,
		PausedTTL:       opts.PausedTTL,
		MaxWarm:         opts.MaxWarm,
		ForkConcurrency: opts.ForkConcurrency,
		WarmTargets:     opts.WarmTargets,
		Fault:           opts.Fault,
	})
}

func initDataplane(app *App, locks appLocks) error {
	previewKeys, err := dataplane.EnsurePreviewKeys(app.State.Credentials())
	if err != nil {
		return err
	}
	app.Dataplane = dataplane.NewPlane(app.State, dataplane.PlaneDependencies{
		Backend:               app.Options.Backend,
		Guest:                 app.Options.Guest,
		SandboxLifecycleLocks: locks.lifecycle,
		SandboxConfigLocks:    locks.config,
		Lifetime:              app.Lifetime,
		Connections:           app.Connections,
		Sandbox:               app.Sandbox,
		Egress:                app.Options.Egress,
	}, dataplane.PlaneOptions{
		Epoch:       app.Epoch,
		PreviewKeys: previewKeys,
	})
	return nil
}

func normalizeOptions(opts *Options) error {
	if opts.StateDir == "" || opts.DataDir == "" {
		return errs.Fail(ErrInvalid, "application.options.directories")
	}
	if opts.Backend == nil || opts.MaxMemoryMiB <= 0 || opts.MaxVCPUs <= 0 || opts.SafetyBytes < 0 {
		return errs.Fail(ErrInvalid, "application.options.budgets")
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
	auditOpts, err := (dataplane.AuditOptions{
		MaxBytes:    opts.AuditMaxBytes,
		MaxArchives: opts.AuditMaxArchives,
		MaxAge:      opts.AuditMaxAge,
	}).Normalize()
	if err != nil {
		return errs.Mark(err, ErrInvalid, "application.options.audit")
	}
	opts.AuditMaxBytes = auditOpts.MaxBytes
	opts.AuditMaxArchives = auditOpts.MaxArchives
	opts.AuditMaxAge = auditOpts.MaxAge
	if err := sandbox.ValidateWarmTargets(opts.WarmTargets, opts.MaxWarm); err != nil {
		return errs.Mark(err, ErrInvalid, "application.options.warm_targets")
	}
	if opts.Egress != nil && (opts.EnableEgress || opts.ConfigureEgress != nil) {
		return errs.Fail(ErrInvalid, "application.options.egress_exclusive")
	}
	if !opts.EnableEgress && opts.ConfigureEgress != nil {
		return errs.Fail(ErrInvalid, "application.options.configure_egress_requires_enable")
	}
	if err := opts.EgressPKI.validate(); err != nil {
		return err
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
