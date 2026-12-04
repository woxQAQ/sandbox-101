package machine

import (
	"context"
	"database/sql"
	"sync"

	"github.com/woxQAQ/haven/execution"
	loomtypes "github.com/woxQAQ/haven/loom/types"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

// SandboxCollaborator bundles the proof reads and transaction participation
// supplied by the sandbox capability. Every func runs inside the caller's
// snapshot or transaction: no commits, no dispatched effects and no workflow
// locks. A nil func marks that capability unavailable for this wiring.
type SandboxCollaborator struct {
	// ReadSandbox loads the current sandbox binding for the owner in the caller's snapshot.
	ReadSandbox func(ctx context.Context, db store.DBTX, sandboxID, tenantID string) (ownership.SandboxRecord, error)
	// ReadActivationProof loads the frozen activation and verifies its resource linkage.
	ReadActivationProof func(ctx context.Context, db store.DBTX, operationID string) (ActivationProof, error)
	// SettingsCount counts persisted settings for the sandbox during cleanup verification.
	SettingsCount func(ctx context.Context, db store.DBTX, sandboxID string) (int64, error)
	// VerifyStopParent checks the original stop link and fence and returns the parent's frozen sandbox state.
	VerifyStopParent func(ctx context.Context, db *sql.Tx, proof StopParentProof) (string, error)
	// VerifyCaptureDiscardParent checks release authority and reports whether the sandbox remains in the frozen state.
	VerifyCaptureDiscardParent func(ctx context.Context, db *sql.Tx, step CaptureDiscardStep, sandbox ownership.SandboxRecord) (bool, error)
	// VerifyCaptureDiscardLink verifies the committed parent link to this failed-capture discard.
	VerifyCaptureDiscardLink func(ctx context.Context, db *sql.Tx, step CaptureDiscardStep) error
	// CurrentSlotBudget resolves the current slot responsibility for this provision source.
	CurrentSlotBudget func(ctx context.Context, db *sql.Tx, sandbox ownership.SandboxRecord, source ResourceStep) (quota.SlotBudget, error)
	// VerifyReleaseDestination checks the destination that assumes slot responsibility on release.
	VerifyReleaseDestination func(ctx context.Context, tx *sql.Tx, source ResourceStep) error
	// VerifyResumeDestination verifies the resume operation and owner named by the slot destination.
	VerifyResumeDestination func(ctx context.Context, tx *sql.Tx, destination *QuotaDestination) (ResumeDestinationProof, error)
	// VerifyProvisionIntent checks the original provision request and current ownership before advancing the step.
	VerifyProvisionIntent func(proofs ResourceProofs, ctx context.Context, tx *sql.Tx, step ResourceStep) (VMRecord, ownership.SandboxRecord, operation.Result, error)
	// PublishInstance records the provisioned instance on its sandbox in the resource transaction.
	PublishInstance func(ctx context.Context, tx *sql.Tx, sandbox ownership.SandboxRecord, instance string) error
	// FailActivation marks a pending activation blocked when provisioning fails.
	FailActivation func(ctx context.Context, tx *sql.Tx, operationID string) error
	// TerminateSandbox records termination under the tenant and operation predicates.
	TerminateSandbox func(ctx context.Context, tx *sql.Tx, termination SandboxTermination) error
	// CompleteRelease finishes the business release in the physical retirement transaction.
	CompleteRelease func(ctx context.Context, tx *sql.Tx, source ResourceStep) error
	// ReturnSleepSlot verifies the frozen resume destination before a failed
	// attempt returns its slot to the reinstated paused sandbox.
	ReturnSleepSlot func(ctx context.Context, tx *sql.Tx, destination *QuotaDestination) error
	// ReinstatePausedSandbox restores the paused sandbox binding after an unsuccessful resume.
	ReinstatePausedSandbox func(ctx context.Context, tx *sql.Tx, destination *QuotaDestination) error
}

// SupplyUsage supplies the allocation owner's retained usage counts. The reads
// use the caller's snapshot and remain separate to retain failure ordering.
type SupplyUsage struct {
	// PoolSnapshotUsers counts warm pool entries retaining the snapshot in the caller's database scope.
	PoolSnapshotUsers func(ctx context.Context, db store.DBTX, tenantID, snapshotID string) (int64, error)
	// VMUsers counts supply references retaining the VM.
	VMUsers func(ctx context.Context, db store.DBTX, vmID string) (int64, error)
}

// SupplyCleanupAuthority identifies the original collector participating in
// admission. Typed nil parents must return false rather than an empty identity.
type SupplyCleanupAuthority interface {
	// SupplyCleanupOperation returns the cleanup operation identity when the parent supplies cleanup authority.
	SupplyCleanupOperation() (string, bool)
}

// VMGuards borrows the shared admission and per-VM lock domains.
type VMGuards struct {
	StoreWriteMu   *sync.Mutex
	LifecycleLocks *execution.KeyedLocks[string]
}

// VMExecution borrows the shared VM guards together with the worker runtime
// that dispatches asynchronous resource steps under those guards. VM-scoped
// workflow services embed it instead of repeating the two fields.
type VMExecution struct {
	VMGuards

	Workers *execution.Workers
}

// ActivationProof carries only the original step identity and resource linkage.
// Settings and business transition decisions remain with sandbox.
type ActivationProof struct {
	OperationID       string
	Key               string
	Hash              string
	Status            string
	Phase             string
	ResourceOperation string
	ResourceHash      string
	ExpectedInstance  string
}

type ProvisionBackend interface {
	StopBackend

	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loomtypes.Config) error
	// Prepare prepares the candidate's private execution files before launch.
	Prepare(ctx context.Context, resource loomtypes.Resource) error
	// Launch starts the VMM process for the candidate generation.
	Launch(ctx context.Context, resource loomtypes.Resource, restore bool) error
	// Boot boots the prepared VM or resumes its restored state.
	Boot(ctx context.Context, resource loomtypes.Resource, restore bool) error
	// Agent performs System portal initialization for the booted instance.
	Agent(ctx context.Context, resource loomtypes.Resource, restore bool) error
}

// StopParentAuthority exposes only the frozen lifecycle identity and whether its
// command permits stopping an activated sandbox. Admission still verifies parent
// intent and the child link in the same transaction.
type StopParentAuthority interface {
	// StoppingOperation identifies the parent lifecycle and whether its action authorizes stopping a running sandbox.
	StoppingOperation() (operationID string, stopping bool)
}

// StopParentProof compares the stop intent, immutable resource birth and current
// sandbox ownership in the caller's original transaction.
type StopParentProof struct {
	Step    StopStep
	Source  ResourceStep
	Sandbox ownership.SandboxRecord
}

type ResumeDestinationProof struct {
	OperationID string
	TenantID    string
	SandboxID   string
}

// SandboxTermination keeps the authenticated tenant predicate separate from the
// serialized sandbox body while fixing the operation that takes termination.
type SandboxTermination struct {
	Sandbox     ownership.SandboxRecord
	OperationID string
	TenantID    string
}

// ReleaseParentAuthority optionally selects a frozen slot destination before
// admission. The boolean distinguishes selection from leaving the source intact.
type ReleaseParentAuthority interface {
	// ReleaseDestination selects the slot handoff authorized by the parent and reports whether one was selected.
	ReleaseDestination(ctx context.Context, tx *sql.Tx, sandbox ownership.SandboxRecord, source ResourceStep) (*QuotaDestination, bool, error)
}

// LifecycleParentAuthority exposes the original parent identity, without moving
// the business lifecycle input or its state transitions into machine.
type LifecycleParentAuthority interface {
	// LifecycleOperation returns the original lifecycle operation that owns the child intent.
	LifecycleOperation() string
}
