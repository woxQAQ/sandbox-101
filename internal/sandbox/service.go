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
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/syncutil"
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
	dataDir              string
	credentials          *credential.Store
	snapshots            *snapshot.Store
	catalog              *Catalog
	backend              hosttypes.Backend
	guest                guest.Agent
	egress               Egress
	connections          ConnectionCloser
	admissionGate        *syncutil.AdmissionGate
	lifetime             *syncutil.Lifetime
	lifecycleLocks       *syncutil.KeyedLocks[string]
	configLocks          *syncutil.KeyedLocks[string]
	vmLocks              *syncutil.KeyedLocks[string]
	idemLocks            *syncutil.ScopedLocks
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
		dataDir:        state.DataDir,
		credentials:    state.Credentials,
		snapshots:      state.Snapshots,
		catalog:        NewCatalog(state),
		backend:        dependencies.Backend,
		guest:          dependencies.Guest,
		egress:         dependencies.Egress,
		connections:    dependencies.Connections,
		admissionGate:  dependencies.AdmissionGate,
		lifetime:       dependencies.Lifetime,
		lifecycleLocks: dependencies.LifecycleLocks,
		configLocks:    dependencies.ConfigLocks,
		vmLocks:        dependencies.VMLocks,
		idemLocks:      dependencies.IdemLocks,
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

func (s *Service) beginMutation() (func(), error) {
	if err := s.admissionGate.Check(); err != nil {
		return nil, err
	}
	if !s.lifetime.Begin() {
		return nil, errs.Fail(syncutil.ErrClosing, "sandbox.begin_mutation")
	}
	return s.lifetime.End, nil
}

type configureParams struct {
	principal auth.Principal
	sandboxID string
	request   types.ConfigureSandboxRequest
	prepared  Settings
	guard     *idemGuard
}

// Configure updates env, policy, and credentials_version for a running sandbox.
// It sets fenced=1 before revoking old connections/egress and clears fenced=0
// only after activation succeeds; failures keep the sandbox fenced.
func (s *Service) Configure(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	req types.ConfigureSandboxRequest,
) (types.Sandbox, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Sandbox{}, errs.Fail(auth.ErrForbidden, "sandbox.configure")
	}
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.configure", "configure requires sandbox_id")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	prepared, err := s.prepareSettings(principal, settingsInput{
		Env:                req.Env,
		Policy:             req.Policy,
		CredentialsVersion: req.CredentialsVersion,
	})
	if err != nil {
		return types.Sandbox{}, err
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  idemActionConfigure,
		Request: canonicalConfigureRequest(req),
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.configureLocked(ctx, configureParams{
			principal: principal,
			sandboxID: sandboxID,
			request:   req,
			prepared:  prepared,
			guard:     guard,
		})
	})
}

func (s *Service) configureLocked(ctx context.Context, params configureParams) (types.Sandbox, error) {
	sandboxID := params.sandboxID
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
	if err := s.revokeEgress(row.ID); err != nil {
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
	end, err := s.beginMutation()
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
	if err := s.revokeEgress(row.ID); err != nil {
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
func (s *Service) Renew(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	req types.RenewSandboxRequest,
) (types.Sandbox, error) {
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.renew", "renew requires sandbox_id")
	}
	end, err := s.beginMutation()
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
		Action:  idemActionRenew,
		Request: req,
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.renewLocked(ctx, principal, sandboxID, req.TTLSeconds, guard)
	})
}

func (s *Service) renewLocked(
	ctx context.Context,
	principal auth.Principal,
	sandboxID string,
	ttlSeconds int64,
	guard *idemGuard,
) (types.Sandbox, error) {
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.Fenced != 0 {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.renew.fenced", slog.String("sandbox", row.ID))
	}
	nextSettings, err := s.computeRenewedSettings(row, settings, ttlSeconds, time.Now().UTC())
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
// concurrent GC expiry or a delete cannot remove snapshot files between
// visibility verification and startClonedVM.
func (s *Service) loadAndPinPublishedSnapshot(
	ctx context.Context,
	principal auth.Principal,
	snapID, kind string,
) (dbgen.Snapshot, SnapshotManifest, func(), error) {
	releasePin := s.snapshots.Pin(snapID)
	snap, manifest, err := s.loadPublishedSnapshot(ctx, principal, snapID, kind)
	if err != nil {
		releasePin()
		return dbgen.Snapshot{}, SnapshotManifest{}, nil, err
	}
	return snap, manifest, releasePin, nil
}

// loadPublishedSnapshot resolves one live published snapshot of the requested
// kind. Wrong kind, wrong tenant, deleted, and expired IDs all read as
// not-found so callers cannot enumerate other tenants' resources.
func (s *Service) loadPublishedSnapshot(
	ctx context.Context,
	principal auth.Principal,
	snapID, kind string,
) (dbgen.Snapshot, SnapshotManifest, error) {
	row, err := dbgen.New(s.database).GetSnapshot(ctx, snapID)
	if err != nil || !publishedSnapshotVisible(principal, row, kind, time.Now().UTC()) {
		return dbgen.Snapshot{}, SnapshotManifest{}, errs.Fail(ErrNotFound, "sandbox.load_snapshot", slog.String("snapshot", snapID))
	}
	manifest, err := s.snapshots.LoadManifest(row.ID, row.ManifestSha256)
	if err != nil {
		return dbgen.Snapshot{}, SnapshotManifest{}, err
	}
	return row, manifest, nil
}
