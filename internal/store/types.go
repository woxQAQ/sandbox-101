package store

import (
	"encoding/json"
	"time"

	"github.com/woxQAQ/silo/types"
)

// InstanceState enumerates the lifecycle states of a hidden physical Instance
// carrier. Transitions follow Standby Cache -> Sandbox -> releasing -> released
// strictly one-way.
type InstanceState string

const (
	InstanceStateStarting  InstanceState = "starting"
	InstanceStateStandby   InstanceState = "standby"
	InstanceStateActive    InstanceState = "active"
	InstanceStateReleasing InstanceState = "releasing"
	InstanceStateReleased  InstanceState = "released"
)

// Valid reports whether s is a defined InstanceState.
func (s InstanceState) Valid() bool {
	switch s {
	case InstanceStateStarting, InstanceStateStandby, InstanceStateActive, InstanceStateReleasing, InstanceStateReleased:
		return true
	}
	return false
}

// PendingOp records an in-flight control-plane mutation crossing external
// physical side effects so startup reconciliation can resolve crashes cleanly.
type PendingOp string

const (
	PendingOpNone      PendingOp = ""
	PendingOpCreate    PendingOp = "create"
	PendingOpFork      PendingOp = "fork"
	PendingOpSetEgress PendingOp = "set_egress"
	PendingOpPause     PendingOp = "pause"
	PendingOpResume    PendingOp = "resume"
	PendingOpDestroy   PendingOp = "destroy"
)

// Valid reports whether op is a defined PendingOp.
func (op PendingOp) Valid() bool {
	switch op {
	case PendingOpNone, PendingOpCreate, PendingOpFork, PendingOpSetEgress, PendingOpPause, PendingOpResume, PendingOpDestroy:
		return true
	}
	return false
}

// IdempotencyPhase tracks whether a write request has crossed its first
// irreversible physical side effect.
type IdempotencyPhase string

const (
	IdempotencyPreEffect      IdempotencyPhase = "pre_effect"
	IdempotencyCrossedEffect  IdempotencyPhase = "crossed_effect"
	IdempotencyCompleted      IdempotencyPhase = "completed"
	IdempotencyOutcomeUnknown IdempotencyPhase = "outcome_unknown"
)

// Valid reports whether p is a defined IdempotencyPhase.
func (p IdempotencyPhase) Valid() bool {
	return p == IdempotencyPreEffect || p == IdempotencyCrossedEffect || p == IdempotencyCompleted || p == IdempotencyOutcomeUnknown
}

// NodeState holds single-row node-level recovery and draining anchors.
type NodeState struct {
	Draining  bool
	BootID    string
	UpdatedAt time.Time
}

// ImageRecord pairs the public Image view with host-local storage metadata.
type ImageRecord struct {
	Image       types.Image
	StorageMeta json.RawMessage
	UpdatedAt   time.Time
}

// SnapshotRecord pairs the public Snapshot view with host-local storage
// metadata and optional internal sleep ownership. An empty InternalSandboxID
// indicates a user-visible Capture snapshot; a non-empty value indicates an
// internal Pause sleep snapshot hidden from public queries.
type SnapshotRecord struct {
	Snapshot          types.Snapshot
	StorageMeta       json.RawMessage
	InternalSandboxID string
	UpdatedAt         time.Time
}

// SandboxRecord pairs the public Sandbox view with internal reconciliation,
// base-image indexing, encrypted egress payload, and pause-snapshot binding.
type SandboxRecord struct {
	Sandbox         types.Sandbox
	BaseImageDigest string
	PendingOp       PendingOp
	PendingMeta     json.RawMessage
	SealedBlob      []byte
	SleepSnapshotID string
	TTLSeconds      uint64
}

// InstanceRecord is the persisted record of a hidden host execution carrier
// (either in Standby Cache when SandboxID is empty, or irreversibly owned by a
// Sandbox once claimed or created for it).
type InstanceRecord struct {
	ID               string
	State            InstanceState
	SandboxID        string
	ImageDigest      string
	SourceSnapshotID string
	BackingBytes     uint64
	Shape            types.Shape
	CgroupPath       string
	BootID           string
	Receipt          json.RawMessage
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// IdempotencyRecord persists a namespace-partitioned idempotency entry with a
// pre-bound deterministic TargetID for OutcomeUnknown reconciliation.
type IdempotencyRecord struct {
	Namespace    string
	Key          string
	Op           string
	RequestHash  []byte
	TargetID     string
	Phase        IdempotencyPhase
	ResponseJSON json.RawMessage
	ErrorCode    types.ErrorCode
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// CapacityLedger aggregates hard resource accounting across all unreleased
// instances and unremoved images/snapshots.
type CapacityLedger struct {
	Committed          types.Capacity
	PreemptibleStandby types.Capacity
	ImageDiskBytes     uint64
	SnapshotDiskBytes  uint64
}

// ImageReadyUpdate finalizes an importing Image into ready state and
// optionally binds a canonical OCI reference to Digest in the same transaction.
type ImageReadyUpdate struct {
	Digest       string
	Reference    string
	Arch         string
	DefaultGuest types.GuestConfig
	StorageMeta  json.RawMessage
	SizeBytes    uint64
	UpdatedAt    time.Time
}

// SnapshotReadyUpdate finalizes a capturing Snapshot into ready state.
type SnapshotReadyUpdate struct {
	ID                string
	CompatFingerprint string
	StorageMeta       json.RawMessage
	SizeBytes         uint64
	UpdatedAt         time.Time
}

// SandboxPendingUpdate records an in-flight mutation before external physical
// side effects, enforcing optional ExpectedRevision (0 disables CAS check).
type SandboxPendingUpdate struct {
	Namespace        string
	SandboxID        string
	ExpectedRevision uint64
	PendingOp        PendingOp
	PendingMeta      json.RawMessage
	UpdatedAt        time.Time
}

// RenewSandboxUpdate extends a Sandbox lease and increments Revision by 1.
type RenewSandboxUpdate struct {
	Namespace        string
	SandboxID        string
	ExpectedRevision uint64
	TTLSeconds       uint64
	ExpiresAt        time.Time
	UpdatedAt        time.Time
}

// SetEgressUpdate atomically persists new host-side egress policy and sealed
// credentials and increments Revision by 1.
type SetEgressUpdate struct {
	Namespace        string
	SandboxID        string
	ExpectedRevision uint64
	Egress           types.EgressSpec
	UpdatedAt        time.Time
}

// SandboxTransitionUpdate commits a Sandbox state transition, clears any
// pending_op, updates sleep snapshot / failure metadata, and increments
// Revision by 1 after initial activation. Create and Fork publish revision 1.
type SandboxTransitionUpdate struct {
	Namespace        string
	SandboxID        string
	ExpectedRevision uint64
	NextState        types.SandboxState
	SleepSnapshotID  string
	FailureReason    string
	UpdatedAt        time.Time
}

// ClaimStandbyRequest atomically claims one standby Instance matching
// (ImageDigest, Shape) and irreversibly assigns it to SandboxID in starting
// state.
type ClaimStandbyRequest struct {
	ImageDigest string
	Shape       types.Shape
	SandboxID   string
	UpdatedAt   time.Time
}

// CompleteIdempotencyUpdate seals a pre_effect or crossed_effect idempotency
// entry into completed state.
type CompleteIdempotencyUpdate struct {
	Namespace    string
	Key          string
	ResponseJSON json.RawMessage
	ErrorCode    types.ErrorCode
	UpdatedAt    time.Time
}
