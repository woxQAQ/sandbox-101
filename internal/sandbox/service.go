package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/guest"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// ProvisionCapacity fixes node-wide VM memory, vCPU, and free-disk safety bounds.
type ProvisionCapacity struct {
	MaxMemoryMiB int64
	MaxVCPUs     int
	SafetyBytes  int64
}

// Dependencies wires the host-effect backends and coordination primitives into Service.
type Dependencies struct {
	Backend        hosttypes.Backend
	Guest          guest.Agent
	Egress         Egress
	Activations    *Activations
	Connections    ConnectionCloser
	AdmissionGate  *syncutil.AdmissionGate
	Lifetime       *syncutil.Lifetime
	LifecycleLocks *syncutil.KeyedLocks[string]
	ConfigLocks    *syncutil.KeyedLocks[string]
	VMLocks        *syncutil.KeyedLocks[string]
	IdemLocks      *syncutil.ScopedLocks
}

// Options configures policy bounds, warm targets, and optional test fault injection.
type Options struct {
	CAPEM           string
	Epoch           string
	Capacity        ProvisionCapacity
	MaxTTL          time.Duration
	PausedTTL       time.Duration
	MaxWarm         int
	ForkConcurrency int
	WarmTargets     []WarmTarget
	Fault           func(string) error
}

// Service owns Silo's synchronous sandbox lifecycle, provisioning, builds,
// forks, warm pool maintenance, startup adoption, and tombstone collection.
type Service struct {
	database             store.TransactionalDB
	stateDir             string
	credentials          *credential.Store
	catalog              *Catalog
	backend              hosttypes.Backend
	guest                guest.Agent
	egress               Egress
	activations          *Activations
	connections          ConnectionCloser
	admissionGate        *syncutil.AdmissionGate
	lifetime             *syncutil.Lifetime
	lifecycleLocks       *syncutil.KeyedLocks[string]
	configLocks          *syncutil.KeyedLocks[string]
	vmLocks              *syncutil.KeyedLocks[string]
	idemLocks            *syncutil.ScopedLocks
	pins                 *SnapshotPins
	forkSem              chan struct{}
	caPEM                string
	epoch                string
	capacity             ProvisionCapacity
	maxTTL               time.Duration
	pausedTTL            time.Duration
	maxWarm              int
	warmTargets          []WarmTarget
	faultHook            func(string) error
	cloneReflinkWarnOnce sync.Once
}

func NewService(state store.Handle, dependencies Dependencies, options Options) *Service {
	maxTTL := options.MaxTTL
	if maxTTL <= 0 {
		maxTTL = time.Hour
	}
	pausedTTL := options.PausedTTL
	if pausedTTL <= 0 {
		pausedTTL = 24 * time.Hour
	}
	maxWarm := options.MaxWarm
	if maxWarm <= 0 {
		maxWarm = 32
	}
	forkConcurrency := options.ForkConcurrency
	if forkConcurrency <= 0 {
		forkConcurrency = defaultForkConcurrency(runtime.NumCPU())
	}
	if forkConcurrency > maxForkBranches {
		forkConcurrency = maxForkBranches
	}
	return &Service{
		database:       state.Database,
		stateDir:       state.Directory,
		credentials:    state.Credentials,
		catalog:        NewCatalog(state.Database, state.Directory),
		backend:        dependencies.Backend,
		guest:          dependencies.Guest,
		egress:         dependencies.Egress,
		activations:    dependencies.Activations,
		connections:    dependencies.Connections,
		admissionGate:  dependencies.AdmissionGate,
		lifetime:       dependencies.Lifetime,
		lifecycleLocks: dependencies.LifecycleLocks,
		configLocks:    dependencies.ConfigLocks,
		vmLocks:        dependencies.VMLocks,
		idemLocks:      dependencies.IdemLocks,
		pins:           &SnapshotPins{},
		forkSem:        make(chan struct{}, forkConcurrency),
		caPEM:          options.CAPEM,
		epoch:          options.Epoch,
		capacity:       options.Capacity,
		maxTTL:         maxTTL,
		pausedTTL:      pausedTTL,
		maxWarm:        maxWarm,
		warmTargets:    slices.Clone(options.WarmTargets),
		faultHook:      options.Fault,
	}
}

func (s *Service) Catalog() *Catalog {
	return s.catalog
}

func (s *Service) fault(point string) error {
	if s.faultHook == nil {
		return nil
	}
	return s.faultHook(point)
}

func (s *Service) beginMutation(checkDrain bool) (func(), error) {
	if err := s.admissionGate.Check(); err != nil {
		return nil, err
	}
	if checkDrain && s.admissionGate.Draining() {
		return nil, errs.Fail(syncutil.ErrDraining, "sandbox.begin_mutation")
	}
	if !s.lifetime.Begin() {
		return nil, errs.Fail(syncutil.ErrClosing, "sandbox.begin_mutation")
	}
	return s.lifetime.End, nil
}

// Claim synchronously provisions a sandbox from either a published OCI image
// (cold start) or a published snapshot (warm pool first, then golden COW clone).
func (s *Service) Claim(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.SandboxDelivery, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.SandboxDelivery{}, errs.Fail(auth.ErrForbidden, "sandbox.claim")
	}
	end, err := s.beginMutation(false)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer end()

	if (cmd.Image == "") == (cmd.SnapshotID == "") {
		return types.SandboxDelivery{}, errs.InvalidInput("sandbox.claim", "claim requires exactly one of image or snapshot_id")
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         types.ActionClaim,
		RejectDraining: true,
		Request:        canonicalClaimCommand(cmd),
	}, func(guard *idemGuard) (types.SandboxDelivery, error) {
		settings, err := s.prepareSettings(principal, cmd)
		if err != nil {
			return types.SandboxDelivery{}, err
		}
		params := claimParams{
			Principal: principal,
			Command:   cmd,
			Settings:  settings,
			Guard:     guard,
		}
		if cmd.SnapshotID != "" {
			return s.claimFromSnapshot(ctx, params)
		}
		return s.claimCold(ctx, params)
	})
}

type claimParams struct {
	Principal auth.Principal
	Command   types.Command
	Settings  Settings
	Guard     *idemGuard
}

type claimReserveParams struct {
	tenantID    string
	sandboxID   string
	tokenDigest string
	settings    Settings
	now         time.Time
	guard       *idemGuard
	imageDigest string
	shape       types.Shape
	snapshotID  string
	memoryHash  string
}

type claimFinalizeParams struct {
	principal     auth.Principal
	sandboxID     string
	token         string
	vm            VMRecord
	settings      Settings
	resetIdentity bool
}

func (s *Service) claimCold(ctx context.Context, params claimParams) (types.SandboxDelivery, error) {
	principal, cmd, settings, guard := params.Principal, params.Command, params.Settings, params.Guard
	if err := validateShape(cmd.Shape); err != nil {
		return types.SandboxDelivery{}, err
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.stateDir, cmd.Image); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return types.SandboxDelivery{}, errs.Mark(err, ErrNotFound, "sandbox.claim_cold.load_image", slog.String("image", cmd.Image))
		}
		return types.SandboxDelivery{}, errs.Mark(err, ErrIncompatible, "sandbox.claim_cold.load_image", slog.String("image", cmd.Image))
	}

	sbID := newID("sb-")
	token, tokenDigest, err := s.issueSandboxToken(sbID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	now := time.Now().UTC()
	settings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
	settings.ActiveEpoch = s.epoch
	settings.ActiveRevision = 1

	vm, err := s.reserveColdClaim(ctx, claimReserveParams{
		tenantID:    principal.TenantID,
		sandboxID:   sbID,
		tokenDigest: tokenDigest,
		settings:    settings,
		now:         now,
		guard:       guard,
		imageDigest: cmd.Image,
		shape:       cmd.Shape,
	})
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	if err := s.startColdVM(ctx, vm); err != nil {
		s.rollbackFailedClaim(sbID, vm, err)
		return types.SandboxDelivery{}, err
	}
	return s.finalizeClaimedSandbox(ctx, claimFinalizeParams{
		principal:     principal,
		sandboxID:     sbID,
		token:         token,
		vm:            vm,
		settings:      settings,
		resetIdentity: false,
	})
}

func (s *Service) reserveColdClaim(ctx context.Context, params claimReserveParams) (VMRecord, error) {
	var vm VMRecord
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if err := tenant.CheckBudget(ctx, tx, params.tenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: params.shape.DiskMiB,
		}); err != nil {
			return err
		}
		var allocErr error
		vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:    params.tenantID,
			SandboxID:   params.sandboxID,
			Purpose:     "sandbox",
			Generation:  1,
			ImageDigest: params.imageDigest,
			Shape:       params.shape,
			HostBytes:   runtimeHostBytes(params.shape),
		})
		if allocErr != nil {
			return allocErr
		}
		if err := store.RequireOne(dbgen.New(tx).InsertSandbox(ctx, dbgen.InsertSandboxParams{
			ID:              params.sandboxID,
			TenantID:        params.tenantID,
			State:           types.StateProvisioning,
			VmID:            vm.ID,
			SnapshotID:      "",
			ImageDigest:     params.imageDigest,
			Vcpus:           int64(params.shape.VCPUs),
			MemoryMib:       params.shape.MemoryMiB,
			DiskMib:         params.shape.DiskMiB,
			ProvisionSource: "cold",
			CreationEpoch:   s.epoch,
			TokenDigest:     params.tokenDigest,
			Settings:        store.MarshalDoc(params.settings),
			ConfigRevision:  1,
			Fenced:          0,
			LastError:       "",
			CreatedAt:       params.now.Format(time.RFC3339Nano),
		})); err != nil {
			return err
		}
		params.guard.MarkMutated()
		return nil
	})
	return vm, err
}

func (s *Service) claimFromSnapshot(ctx context.Context, params claimParams) (types.SandboxDelivery, error) {
	principal, cmd, settings, guard := params.Principal, params.Command, params.Settings, params.Guard
	snap, manifest, releasePin, err := s.loadAndPinPublishedSnapshot(ctx, principal, cmd.SnapshotID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer releasePin()
	zeroShape := types.Shape{}
	if cmd.Shape != zeroShape && cmd.Shape != manifest.Shape {
		return types.SandboxDelivery{}, errs.InvalidInput("sandbox.claim_snapshot", "snapshot claim cannot override snapshot shape")
	}

	sbID := newID("sb-")
	token, tokenDigest, err := s.issueSandboxToken(sbID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	now := time.Now().UTC()
	settings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
	settings.ActiveEpoch = s.epoch
	settings.ActiveRevision = 1

	vm, fromWarm, err := s.reserveSnapshotClaim(ctx, claimReserveParams{
		tenantID:    principal.TenantID,
		sandboxID:   sbID,
		tokenDigest: tokenDigest,
		settings:    settings,
		now:         now,
		guard:       guard,
		imageDigest: manifest.Image,
		shape:       manifest.Shape,
		snapshotID:  snap.ID,
		memoryHash:  manifest.Files["ch/memory-ranges"],
	})
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	if !fromWarm {
		if err := s.startClonedVM(ctx, vm, snap, manifest); err != nil {
			s.rollbackFailedClaim(sbID, vm, err)
			return types.SandboxDelivery{}, err
		}
	}
	return s.finalizeClaimedSandbox(ctx, claimFinalizeParams{
		principal:     principal,
		sandboxID:     sbID,
		token:         token,
		vm:            vm,
		settings:      settings,
		resetIdentity: true,
	})
}

func (s *Service) reserveSnapshotClaim(ctx context.Context, params claimReserveParams) (VMRecord, bool, error) {
	var (
		vm              VMRecord
		fromWarm        bool
		provisionSource = "golden"
	)
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if err := tenant.CheckBudget(ctx, tx, params.tenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: params.shape.DiskMiB,
		}); err != nil {
			return err
		}
		if warmVM, ok, warmErr := s.tryClaimWarmVMInTx(ctx, tx, warmClaimParams{
			TenantID:   params.tenantID,
			SnapshotID: params.snapshotID,
			SandboxID:  params.sandboxID,
		}); warmErr != nil {
			return warmErr
		} else if ok {
			vm = warmVM
			fromWarm = true
			provisionSource = "warm"
		} else {
			var allocErr error
			vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:          params.tenantID,
				SandboxID:         params.sandboxID,
				Purpose:           "sandbox",
				Generation:        1,
				ImageDigest:       params.imageDigest,
				Shape:             params.shape,
				BackingSnapshotID: params.snapshotID,
				MemoryDigest:      params.memoryHash,
				HostBytes:         runtimeHostBytes(params.shape),
			})
			if allocErr != nil {
				return allocErr
			}
		}
		if err := store.RequireOne(dbgen.New(tx).InsertSandbox(ctx, dbgen.InsertSandboxParams{
			ID:              params.sandboxID,
			TenantID:        params.tenantID,
			State:           types.StateProvisioning,
			VmID:            vm.ID,
			SnapshotID:      "",
			ImageDigest:     params.imageDigest,
			Vcpus:           int64(params.shape.VCPUs),
			MemoryMib:       params.shape.MemoryMiB,
			DiskMib:         params.shape.DiskMiB,
			ProvisionSource: provisionSource,
			CreationEpoch:   s.epoch,
			TokenDigest:     params.tokenDigest,
			Settings:        store.MarshalDoc(params.settings),
			ConfigRevision:  1,
			Fenced:          0,
			LastError:       "",
			CreatedAt:       params.now.Format(time.RFC3339Nano),
		})); err != nil {
			return err
		}
		params.guard.MarkMutated()
		return nil
	})
	return vm, fromWarm, err
}

func (s *Service) rollbackFailedClaim(sandboxID string, vm VMRecord, cause error) {
	bg := context.Background()
	if revErr := s.activations.RevokeEgressBinding(sandboxID); revErr != nil {
		slog.Warn("silo failed to revoke egress during claim rollback", "sandbox", sandboxID, errs.LogAttr(revErr))
	}
	if txErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		if _, err := dbgen.New(tx).MarkSandboxTerminated(bg, dbgen.MarkSandboxTerminatedParams{
			LastError: publicSandboxFailure(cause),
			ID:        sandboxID,
		}); err != nil {
			return err
		}
		_, err := dbgen.New(tx).MarkVMDeleting(bg, vm.ID)
		return err
	}); txErr != nil {
		slog.Warn("silo failed to record claim rollback in db", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(txErr))
	}
	if cleanErr := s.cleanupVM(bg, vm); cleanErr != nil {
		slog.Warn("silo deferred failed claim VM cleanup", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(cleanErr))
	}
}

func (s *Service) finalizeClaimedSandbox(ctx context.Context, params claimFinalizeParams) (types.SandboxDelivery, error) {
	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             params.vm,
		SandboxID:      params.sandboxID,
		TenantID:       params.principal.TenantID,
		Settings:       params.settings,
		ActiveRevision: params.settings.ActiveRevision,
		ResetIdentity:  params.resetIdentity,
	})
	if err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	if err := s.persistVMRunning(ctx, params.vm, params.settings.Policy.Mode, directPolicy); err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	settings := params.settings
	settings.Deadline = time.Now().UTC().Add(time.Duration(settings.TTLSeconds) * time.Second)
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
			VmID:     params.vm.ID,
			Settings: store.MarshalDoc(settings),
			ID:       params.sandboxID,
		}))
	}); err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	view, err := s.catalog.Get(ctx, params.principal, params.sandboxID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	return types.SandboxDelivery{
		Sandbox: view,
		Token:   params.token,
	}, nil
}

type configureParams struct {
	principal auth.Principal
	cmd       types.Command
	prepared  Settings
	guard     *idemGuard
}

// Configure updates env, policy, and credentials_version for a running sandbox.
// It sets fenced=1 before revoking old connections/egress and clears fenced=0
// only after activation succeeds; failures keep the sandbox fenced.
func (s *Service) Configure(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.Sandbox, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Sandbox{}, errs.Fail(auth.ErrForbidden, "sandbox.configure")
	}
	if cmd.SandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.configure", "configure requires sandbox_id")
	}
	end, err := s.beginMutation(false)
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	prepared, err := s.prepareSettings(principal, cmd)
	if err != nil {
		return types.Sandbox{}, err
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  types.ActionConfigure,
		Request: canonicalConfigureCommand(cmd, prepared),
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.configureLocked(ctx, configureParams{
			principal: principal,
			cmd:       cmd,
			prepared:  prepared,
			guard:     guard,
		})
	})
}

func (s *Service) configureLocked(ctx context.Context, params configureParams) (types.Sandbox, error) {
	sandboxID := params.cmd.SandboxID
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, oldSettings, err := s.loadAuthorizedSandbox(ctx, params.principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State != types.StateRunning || row.VmID == "" {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.configure.not_running",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	if !time.Now().UTC().Before(oldSettings.Deadline) {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.configure.lease_expired", slog.String("sandbox", sandboxID))
	}
	vm, err := s.loadVM(ctx, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}

	// Fence before mutating live egress/network state.
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		if err := store.RequireOne(dbgen.New(tx).SetSandboxFence(ctx, dbgen.SetSandboxFenceParams{
			Fenced: 1,
			ID:     row.ID,
		})); err != nil {
			return err
		}
		params.guard.MarkMutated()
		return nil
	}); err != nil {
		return types.Sandbox{}, err
	}
	if s.connections != nil {
		s.connections.CloseSandboxConnections(row.ID)
	}
	if err := s.activations.RevokeEgressBinding(row.ID); err != nil {
		return types.Sandbox{}, err
	}

	nextSettings := oldSettings
	nextSettings.Env = maps.Clone(params.prepared.Env)
	nextSettings.Policy = params.prepared.Policy
	nextSettings.Secrets = maps.Clone(params.prepared.Secrets)
	nextSettings.CredentialsVersion = params.prepared.CredentialsVersion
	nextSettings.ActiveEpoch = s.epoch
	nextSettings.ActiveRevision = oldSettings.ActiveRevision + 1

	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             vm,
		SandboxID:      row.ID,
		TenantID:       row.TenantID,
		Settings:       nextSettings,
		ActiveRevision: nextSettings.ActiveRevision,
		ResetIdentity:  false,
	})
	if err != nil {
		return types.Sandbox{}, err
	}
	if err := s.persistVMNetwork(ctx, vm.ID, nextSettings.Policy.Mode, directPolicy); err != nil {
		return types.Sandbox{}, err
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxSettings(ctx, dbgen.UpdateSandboxSettingsParams{
			Settings:       store.MarshalDoc(nextSettings),
			Fenced:         0,
			ID:             row.ID,
			ConfigRevision: row.ConfigRevision,
		}))
	}); err != nil {
		return types.Sandbox{}, err
	}
	return s.catalog.Get(ctx, params.principal, row.ID)
}

// Rebind re-applies a running sandbox's saved settings under the current daemon
// epoch without extending its lease deadline. Used after daemon restart or when
// direct network verification detects drift.
func (s *Service) Rebind(ctx context.Context, principal auth.Principal, sandboxID string, expectedRevision int64) (types.Sandbox, error) {
	end, err := s.beginMutation(false)
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, oldSettings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State != types.StateRunning || row.VmID == "" || row.Fenced != 0 {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rebind.invalid_state",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	if expectedRevision > 0 && row.ConfigRevision != expectedRevision {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rebind.revision_changed", slog.String("sandbox", sandboxID))
	}
	if !time.Now().UTC().Before(oldSettings.Deadline) {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.rebind.lease_expired", slog.String("sandbox", sandboxID))
	}
	vm, err := s.loadVM(ctx, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}

	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).SetSandboxFence(ctx, dbgen.SetSandboxFenceParams{
			Fenced: 1,
			ID:     row.ID,
		}))
	}); err != nil {
		return types.Sandbox{}, err
	}
	if s.connections != nil {
		s.connections.CloseSandboxConnections(row.ID)
	}
	if err := s.activations.RevokeEgressBinding(row.ID); err != nil {
		return types.Sandbox{}, err
	}

	nextSettings := oldSettings
	nextSettings.ActiveEpoch = s.epoch
	nextSettings.ActiveRevision = oldSettings.ActiveRevision + 1

	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             vm,
		SandboxID:      row.ID,
		TenantID:       row.TenantID,
		Settings:       nextSettings,
		ActiveRevision: nextSettings.ActiveRevision,
		ResetIdentity:  false,
	})
	if err != nil {
		return types.Sandbox{}, err
	}
	if err := s.persistVMNetwork(ctx, vm.ID, nextSettings.Policy.Mode, directPolicy); err != nil {
		return types.Sandbox{}, err
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxSettings(ctx, dbgen.UpdateSandboxSettingsParams{
			Settings:       store.MarshalDoc(nextSettings),
			Fenced:         0,
			ID:             row.ID,
			ConfigRevision: row.ConfigRevision,
		}))
	}); err != nil {
		return types.Sandbox{}, err
	}
	return s.catalog.Get(ctx, principal, row.ID)
}

// Renew extends a running or paused sandbox lease and increments config_revision
// without disturbing active data-plane connections or egress bindings.
func (s *Service) Renew(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.Sandbox, error) {
	if cmd.SandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.renew", "renew requires sandbox_id")
	}
	end, err := s.beginMutation(false)
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	scopeID := principal.TenantID
	if principal.SandboxID != "" {
		scopeID = principal.SandboxID
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: scopeID,
		Key:     key,
		Action:  types.ActionRenew,
		Request: cmd,
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.renewLocked(ctx, principal, cmd, guard)
	})
}

func (s *Service) renewLocked(ctx context.Context, principal auth.Principal, cmd types.Command, guard *idemGuard) (types.Sandbox, error) {
	unlockCfg := s.configLocks.Lock(cmd.SandboxID)
	defer unlockCfg()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, cmd.SandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.Fenced != 0 {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.renew.fenced", slog.String("sandbox", row.ID))
	}
	nextSettings, err := s.computeRenewedSettings(row, settings, cmd.TTLSeconds, time.Now().UTC())
	if err != nil {
		return types.Sandbox{}, err
	}

	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		if err := store.RequireOne(dbgen.New(tx).UpdateSandboxSettings(ctx, dbgen.UpdateSandboxSettingsParams{
			Settings:       store.MarshalDoc(nextSettings),
			Fenced:         0,
			ID:             row.ID,
			ConfigRevision: row.ConfigRevision,
		})); err != nil {
			return err
		}
		guard.MarkMutated()
		return nil
	}); err != nil {
		return types.Sandbox{}, err
	}
	return s.catalog.Get(ctx, principal, row.ID)
}

func (s *Service) computeRenewedSettings(row dbgen.Sandbox, settings Settings, ttlSeconds int64, now time.Time) (Settings, error) {
	switch row.State {
	case types.StateRunning:
		if !now.Before(settings.Deadline) {
			return Settings{}, errs.Fail(ErrConflict, "sandbox.renew.lease_expired", slog.String("sandbox", row.ID))
		}
		ttl := ttlSeconds
		if ttl == 0 {
			ttl = settings.TTLSeconds
		}
		if ttl < 1 || ttl > int64(s.maxTTL.Seconds()) {
			return Settings{}, errs.InvalidInput("sandbox.renew", "lease duration exceeds host bound")
		}
		settings.TTLSeconds = ttl
		if next := now.Add(time.Duration(ttl) * time.Second); next.After(settings.Deadline) {
			settings.Deadline = next
		}
		return settings, nil
	case types.StatePaused:
		if !now.Before(settings.PausedUntil) {
			return Settings{}, errs.Fail(ErrConflict, "sandbox.renew.paused_expired", slog.String("sandbox", row.ID))
		}
		ttl := ttlSeconds
		if ttl == 0 {
			ttl = int64(s.pausedTTL.Seconds())
		}
		if ttl < 1 || ttl > int64(s.pausedTTL.Seconds()) {
			return Settings{}, errs.InvalidInput("sandbox.renew", "paused lease duration exceeds host bound")
		}
		if next := now.Add(time.Duration(ttl) * time.Second); next.After(settings.PausedUntil) {
			settings.PausedUntil = next
		}
		return settings, nil
	default:
		return Settings{}, errs.Fail(ErrConflict, "sandbox.renew.invalid_state",
			slog.String("sandbox", row.ID),
			slog.String("state", row.State),
		)
	}
}

// RenewActivityLease advances a running sandbox's deadline on data-plane admission
// when auto_renew is enabled, incrementing config_revision while preserving ActiveRevision.
// Caller must hold ConfigLocks.Lock(sandboxID).
func (s *Service) RenewActivityLease(ctx context.Context, sandboxID string, expectedRevision int64, settings Settings) (time.Time, error) {
	if !settings.AutoRenew {
		return settings.Deadline, nil
	}
	next := time.Now().UTC().Add(time.Duration(settings.TTLSeconds) * time.Second)
	if next.After(settings.Deadline) {
		settings.Deadline = next
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxSettings(ctx, dbgen.UpdateSandboxSettingsParams{
			Settings:       store.MarshalDoc(settings),
			Fenced:         0,
			ID:             sandboxID,
			ConfigRevision: expectedRevision,
		}))
	}); err != nil {
		return time.Time{}, err
	}
	return settings.Deadline, nil
}

func (s *Service) issueSandboxToken(sandboxID string) (string, string, error) {
	if s.credentials == nil {
		return "", "", errs.Fail(ErrIncompatible, "sandbox.issue_token.store_unavailable")
	}
	token, err := s.credentials.EnsureSandboxToken(sandboxID, "")
	if err != nil {
		return "", "", err
	}
	return token, auth.TokenDigest(token), nil
}

func (s *Service) loadAuthorizedSandbox(ctx context.Context, principal auth.Principal, id string) (dbgen.Sandbox, Settings, error) {
	row, err := dbgen.New(s.database).GetSandbox(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return dbgen.Sandbox{}, Settings{}, errs.Fail(ErrNotFound, "sandbox.load", slog.String("sandbox", id))
	}
	if err != nil {
		return dbgen.Sandbox{}, Settings{}, err
	}
	if err := authorizeSandbox(principal, row.ID, row.TenantID); err != nil {
		return dbgen.Sandbox{}, Settings{}, err
	}
	settings, present, err := store.UnmarshalDoc[Settings](row.Settings)
	if err != nil || !present {
		if row.State == types.StateQuarantined || (row.State == types.StateTerminated && row.QuarantineReason != "") {
			return row, Settings{}, nil
		}
		if err != nil {
			return dbgen.Sandbox{}, Settings{}, err
		}
		return dbgen.Sandbox{}, Settings{}, fmt.Errorf("sandbox %s has empty settings", id)
	}
	return row, settings, nil
}

func (s *Service) loadVM(ctx context.Context, vmID string) (VMRecord, error) {
	row, err := dbgen.New(s.database).GetVM(ctx, vmID)
	if errors.Is(err, sql.ErrNoRows) {
		return VMRecord{}, errs.Fail(ErrNotFound, "sandbox.load_vm", slog.String("vm", vmID))
	}
	if err != nil {
		return VMRecord{}, err
	}
	return decodeVMRow(row)
}

// loadAndPinPublishedSnapshot acquires SnapshotPins before reading SQLite so
// concurrent GC expiry or DeleteCheckpoint cannot delete snapshot files between
// visibility verification and startClonedVM.
func (s *Service) loadAndPinPublishedSnapshot(ctx context.Context, principal auth.Principal, snapID string) (dbgen.Snapshot, SnapshotManifest, func(), error) {
	releasePin := s.pins.Acquire(snapID)
	snap, manifest, err := s.loadPublishedSnapshot(ctx, principal, snapID)
	if err != nil {
		releasePin()
		return dbgen.Snapshot{}, SnapshotManifest{}, nil, err
	}
	return snap, manifest, releasePin, nil
}

func (s *Service) loadPublishedSnapshot(ctx context.Context, principal auth.Principal, snapID string) (dbgen.Snapshot, SnapshotManifest, error) {
	row, err := dbgen.New(s.database).GetSnapshot(ctx, snapID)
	if errors.Is(err, sql.ErrNoRows) || row.State != "ready" || row.Published != 1 || isSnapshotExpired(row, time.Now().UTC()) {
		return dbgen.Snapshot{}, SnapshotManifest{}, errs.Fail(ErrNotFound, "sandbox.load_snapshot", slog.String("snapshot", snapID))
	}
	if err != nil {
		return dbgen.Snapshot{}, SnapshotManifest{}, err
	}
	if !principal.Root && row.TenantID != principal.TenantID {
		return dbgen.Snapshot{}, SnapshotManifest{}, errs.Fail(auth.ErrNotVisible, "sandbox.load_snapshot", slog.String("snapshot", snapID))
	}
	manifest, err := decodeSnapshotManifest(row.Manifest)
	if err != nil {
		return dbgen.Snapshot{}, SnapshotManifest{}, err
	}
	return row, manifest, nil
}
