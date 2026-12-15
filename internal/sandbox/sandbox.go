// Package sandbox owns Silo's resource-centric control plane for sandboxes,
// VMs, snapshots, warm pool targets, builds, forks, and reconciliation.
package sandbox

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/types"
)

// ProvisionCapacity fixes node-wide VM memory, vCPU, and free-disk safety bounds.
type ProvisionCapacity struct {
	MaxMemoryMiB int64
	MaxVCPUs     int
	SafetyBytes  int64
}

// ImageResolver resolves a tenant's image reference to a digest.
type ImageResolver interface {
	Resolve(ctx context.Context, tenantID, input string) (string, error)
}

// Guest drives Control and Workload guest-agent RPCs during sandbox activation,
// capture freeze/thaw barriers, and template builds.
type Guest interface {
	Info(ctx context.Context, resource host.Resource) error
	Activate(ctx context.Context, resource host.Resource, activation host.GuestActivation) (host.GuestFreeze, error)
	Freeze(ctx context.Context, resource host.Resource, opID string) (host.GuestFreeze, error)
	Thaw(ctx context.Context, resource host.Resource, req host.GuestThawRequest) (host.GuestFreeze, error)
	SyncClock(ctx context.Context, resource host.Resource) error
	PrepareTemplate(ctx context.Context, resource host.Resource) error
	Exec(ctx context.Context, resource host.Resource, command string) error
}

// Dependencies wires the host-effect backends and coordination primitives into Service.
type Dependencies struct {
	Images        ImageResolver
	Backend       host.Backend
	Guest         Guest
	Egress        Egress
	Connections   ConnectionCloser
	AdmissionGate *syncx.AdmissionGate
	Lifetime      *syncx.Lifetime
	Locks         *Locks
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
	backend              host.Backend
	guest                Guest
	egress               Egress
	connections          ConnectionCloser
	admissionGate        *syncx.AdmissionGate
	images               ImageResolver
	lifetime             *syncx.Lifetime
	lifecycleLocks       *syncx.KeyedLocks[string]
	configLocks          *syncx.KeyedLocks[string]
	vmLocks              *syncx.KeyedLocks[string]
	idemLocks            *syncx.ScopedLocks
	forkSem              chan struct{}
	caPEM                string
	epoch                string
	capacity             ProvisionCapacity
	maxTTL               time.Duration
	pausedTTL            time.Duration
	maxWarm              int
	warmTargets          []WarmTarget
	faultHook            func(string) error
	recoveryTimeout      time.Duration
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
	locks := dependencies.Locks
	if locks == nil {
		locks = NewLocks()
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
		images:         dependencies.Images,
		lifetime:       dependencies.Lifetime,
		lifecycleLocks: locks.Lifecycle,
		configLocks:    locks.Config,
		vmLocks:        locks.VM,
		idemLocks:      locks.Idem,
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
		return nil, errs.Fail(syncx.ErrClosing, "sandbox.begin_mutation")
	}
	return s.lifetime.End, nil
}

func setSandboxFenceInTx(ctx context.Context, tx *sql.Tx, sandboxID, reason string) error {
	q := dbgen.New(tx)
	row, err := q.GetSandbox(ctx, sandboxID)
	if err != nil {
		return err
	}
	settings, present, err := store.UnmarshalDoc[Settings](row.Settings)
	if err != nil {
		return err
	}
	if !present {
		return fmt.Errorf("sandbox %s has empty settings", sandboxID)
	}
	settings.FenceReason = reason
	return store.RequireOne(q.SetSandboxFence(ctx, dbgen.SetSandboxFenceParams{
		Fenced:   1,
		Settings: store.MarshalDoc(settings),
		ID:       sandboxID,
	}))
}

const fencePersistTimeout = 5 * time.Second

func (s *Service) fenceSandbox(ctx context.Context, sandboxID, reason string) {
	if sandboxID == "" {
		return
	}
	fenceCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fencePersistTimeout)
	defer cancel()
	if err := store.WithWriteTx(fenceCtx, s.database, func(tx *sql.Tx) error {
		return setSandboxFenceInTx(fenceCtx, tx, sandboxID, reason)
	}); err != nil {
		slog.Warn("silo failed to fence sandbox", "sandbox", sandboxID, "reason", reason, errs.LogAttr(err))
	}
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

// Pin acquisition and reference removal serialize on the same writer.
func (s *Service) loadAndPinResource(
	ctx context.Context,
	principal auth.Principal,
	ref resourceRef,
) (dbgen.Snapshot, SnapshotManifest, func(), error) {
	return s.pinSource(ctx, func(tx *sql.Tx) (dbgen.Snapshot, error) {
		return resourceSnapshot(ctx, dbgen.New(tx), principal, ref)
	})
}

func newID(prefix string) string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(raw[:])
}

func hashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
