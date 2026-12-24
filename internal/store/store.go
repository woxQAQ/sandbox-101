// Package store owns Silo's embedded SQLite schema, migrations, sqlc bindings,
// and short serialized write transactions. Only internal/core may import this
// package (enforced by depguard).
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/store/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

// Default SQLite connection pool and lock wait parameters.
const (
	DefaultBusyTimeout  = 5 * time.Second
	DefaultReadPoolSize = 4
)

// Config configures the embedded SQLite state store.
type Config struct {
	Path         string
	BusyTimeout  time.Duration
	ReadPoolSize int
}

// Store encapsulates Silo's single-writer BEGIN IMMEDIATE SQLite connection and
// read-only query_only pool.
type Store struct {
	writer  *sql.DB
	readers *sql.DB
}

type reader struct {
	ctx context.Context
	q   *dbgen.Queries
}

type transaction struct {
	reader

	capacityDirty bool
}

func (t *transaction) CapacityDirty() bool {
	return t.capacityDirty
}

// Open opens and migrates the SQLite store with WAL mode, foreign_keys=ON,
// busy_timeout, a single serialized write connection, and a read-only pool.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.BusyTimeout == 0 {
		cfg.BusyTimeout = DefaultBusyTimeout
	}
	if cfg.ReadPoolSize == 0 {
		cfg.ReadPoolSize = DefaultReadPoolSize
	}
	writer, err := openPool(ctx, cfg, false)
	if err != nil {
		return nil, err
	}
	if err := migrate(ctx, writer); err != nil {
		return nil, errors.Join(err, writer.Close())
	}
	readers, err := openPool(ctx, cfg, true)
	if err != nil {
		return nil, errors.Join(err, writer.Close())
	}
	return &Store{
		writer:  writer,
		readers: readers,
	}, nil
}

// Close releases all SQLite read and write connections.
func (s *Store) Close() error {
	return errors.Join(s.readers.Close(), s.writer.Close())
}

// ReadTx executes fn against a read-only snapshot transaction on the read pool.
func (s *Store) ReadTx(ctx context.Context, fn func(Reader) error) error {
	return runTx(ctx, s.readers, true, func(tx *sql.Tx) error {
		return fn(reader{
			ctx: ctx,
			q:   dbgen.New(tx),
		})
	})
}

// WriteTx serializes fn under the single-writer lock inside a BEGIN IMMEDIATE
// transaction. Callbacks expose strictly synchronous SQL methods and must never
// perform external host, VMM, unpack, IPC, or guest I/O.
func (s *Store) WriteTx(ctx context.Context, fn func(Tx) error) error {
	return runTx(ctx, s.writer, false, func(tx *sql.Tx) error {
		return fn(&transaction{
			reader: reader{
				ctx: ctx,
				q:   dbgen.New(tx),
			},
		})
	})
}

// Reader exposes synchronous read-only queries bound to an active transaction.
// Namespace-scoped lookups return types.ErrCodeNotFound for missing or
// cross-namespace targets (and hide internal sleep snapshots from visible APIs).
type Reader interface {
	GetNodeState() (NodeState, error)

	GetImage(digest string) (ImageRecord, error)
	// ResolveReadyImageByReference looks up the ready Image currently bound to
	// a canonical OCI reference in image_references, returning NotFound when
	// unbound or not in ready state.
	ResolveReadyImageByReference(reference string) (ImageRecord, error)
	ListImages(req types.ListImagesRequest) ([]ImageRecord, string, error)
	ListDeletingImages() ([]ImageRecord, error)

	GetSnapshot(namespace, id string) (SnapshotRecord, error)
	GetInternalSnapshot(id string) (SnapshotRecord, error)
	ListSnapshots(namespace string, req types.ListSnapshotsRequest) ([]SnapshotRecord, string, error)
	ListDeletingSnapshots() ([]SnapshotRecord, error)

	GetSandbox(namespace, id string) (SandboxRecord, error)
	GetSandboxByID(id string) (SandboxRecord, error)
	ListSandboxes(namespace string, req types.ListSandboxesRequest) ([]SandboxRecord, string, error)
	ListExpiredSandboxes(now time.Time, limit int) ([]SandboxRecord, error)
	ListPendingSandboxes() ([]SandboxRecord, error)
	ListPausedSandboxes() ([]SandboxRecord, error)
	ListRunningSandboxes() ([]SandboxRecord, error)

	GetInstance(id string) (InstanceRecord, error)
	GetLiveInstanceForSandbox(sandboxID string) (InstanceRecord, error)
	ListUnreleasedInstances() ([]InstanceRecord, error)
	ListReleasingInstances(limit int) ([]InstanceRecord, error)
	ListStandbyInstances(imageDigest string, shape types.Shape) ([]InstanceRecord, error)
	ListEvictableStandbyInstances(limit int) ([]InstanceRecord, error)
	CountUnreleasedInstancesForImage(digest string) (int64, error)
	CountUnreleasedInstancesForSnapshot(snapshotID string) (int64, error)

	GetIdempotency(namespace, key string) (IdempotencyRecord, error)

	ComputeCapacityLedger() (CapacityLedger, error)
}

// Tx exposes synchronous read/write operations inside a single serialized
// BEGIN IMMEDIATE transaction, enforcing OCC revisions, reference integrity,
// one-way Instance transitions, and idempotency side-effect boundaries.
type Tx interface {
	Reader

	// CapacityDirty reports whether this transaction executed any mutation that
	// may change ComputeCapacityLedger().
	CapacityDirty() bool

	UpsertNodeState(state NodeState) error

	CreateImage(rec ImageRecord) error
	// EnsureImportingImage inserts a new importing Image row for digest when
	// absent (returning created=true). When digest already exists in importing
	// or ready state it returns that record with created=false; when digest is
	// draining in deleting state it returns types.ErrCodeConflict.
	EnsureImportingImage(digest string, now time.Time) (ImageRecord, bool, error)
	// RecordImportingImage persists the layer inventory and disk charge before installation.
	RecordImportingImage(update ImageReadyUpdate) error
	// MarkImageReady transitions an importing Image to ready and, when
	// update.Reference is non-empty, atomically binds that canonical OCI
	// reference to update.Digest in the same transaction.
	MarkImageReady(update ImageReadyUpdate) error
	// UpsertImageReference atomically binds or refreshes a canonical OCI
	// reference to an existing ready Image digest (returning NotFound if digest
	// does not exist or Conflict if it is not ready).
	UpsertImageReference(reference, digest string, now time.Time) error
	// MarkImportingImagesDeleting batch-transitions any residual importing
	// Images to deleting during startup reconciliation.
	MarkImportingImagesDeleting(now time.Time) (int64, error)
	// MarkImageDeleting rejects with Conflict if any non-destroyed Sandbox or
	// unremoved Snapshot references digest; otherwise unbinds all
	// image_references targeting digest, marks the Image deleting, and
	// atomically invalidates its Standby Cache instances to releasing.
	MarkImageDeleting(digest string, now time.Time) (int64, error)
	// DeleteImageRecord removes a deleting Image row only after all referencing
	// Sandboxes are destroyed, Snapshots are removed, and Instances are released.
	DeleteImageRecord(digest string) error

	CreateSnapshot(rec SnapshotRecord) error
	MarkSnapshotReady(update SnapshotReadyUpdate) error
	// MarkSnapshotDeleting verifies namespace ownership and user visibility
	// (internal_sandbox_id IS NULL -> NotFound otherwise), rejects with Conflict
	// if any non-destroyed Sandbox or unreleased Instance references it, then
	// marks the Snapshot deleting.
	MarkSnapshotDeleting(namespace, id string, now time.Time) error
	MarkInternalSnapshotDeleting(id string, now time.Time) error
	// DeleteSnapshotRecord removes a deleting/aborted Snapshot row only when no
	// non-destroyed Sandbox or unreleased Instance references it.
	DeleteSnapshotRecord(id string) error

	CreateSandbox(rec SandboxRecord) error
	SetSandboxPending(update SandboxPendingUpdate) (SandboxRecord, error)
	ClearSandboxPending(id string, now time.Time) error
	RenewSandbox(update RenewSandboxUpdate) (SandboxRecord, error)
	SetSandboxEgress(update SetEgressUpdate) (SandboxRecord, error)
	CommitSandboxTransition(update SandboxTransitionUpdate) (SandboxRecord, error)

	CreateInstance(rec InstanceRecord) error
	MarkInstanceStandby(id string, receipt json.RawMessage, now time.Time) error
	ClaimStandbyInstance(req ClaimStandbyRequest) (InstanceRecord, error)
	MarkInstanceActive(id string, receipt json.RawMessage, now time.Time) error
	MarkInstanceReleasing(id string, now time.Time) error
	MarkInstanceReleased(id string, now time.Time) error
	MarkAllStandbyReleasing(now time.Time) (int64, error)
	DeleteReleasedInstancesBefore(cutoff time.Time) (int64, error)

	// ReserveIdempotency inserts a pre_effect entry for (namespace, key) when
	// absent (returning reserved=true). When an entry exists with a different
	// RequestHash it returns types.ErrCodeConflict; with an identical hash it
	// returns the existing record with reserved=false.
	ReserveIdempotency(rec IdempotencyRecord) (IdempotencyRecord, bool, error)
	MarkIdempotencyCrossedEffect(namespace, key string, now time.Time) error
	CompleteIdempotency(update CompleteIdempotencyUpdate) error
	DeleteAllPreEffectIdempotency() error
	DiscardCapturingSnapshots(now time.Time) error
	SetInstanceBackingBytes(id string, size uint64) error
	DeletePreEffectIdempotency(namespace, key string) error
	SealCrossedEffectIdempotency(now time.Time) (int64, error)
}
