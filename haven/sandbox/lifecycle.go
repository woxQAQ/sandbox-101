package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

type LifecycleBackend interface {
	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loom.Config) error
}

type LifecycleOptions struct {
	Backend   LifecycleBackend
	MaxTTL    time.Duration
	PausedTTL time.Duration
	Fault     func(string) error
}

type LifecycleDependencies struct {
	StoreWriteMu           execution.Guard
	TenantIdempotencyLocks *operation.IdempotencyLocks
	SandboxConfigLocks     *execution.KeyedLocks[string]
	SandboxLifecycleLocks  *execution.KeyedLocks[string]
	Gate                   execution.AdmissionGate
	Workers                *execution.Workers
	Registry               *ephemeral.Registry
	Proofs                 machine.ResourceProofs
	Committer              *operation.Committer
	CommandIdentity        *operation.CommandIdentity
	AdmissionPolicy        *AdmissionPolicy
	Activations            *Activations
	WarmClaims             *WarmClaims
	Provisioning           *ResourceCoordinator
	Captures               *machine.Captures
	Stops                  *machine.Stops
	VMReclamation          *machine.VMReclamation
	CaptureDiscard         *machine.CaptureDiscard
	CaptureCleanup         *machine.CaptureCleanup
	DirectPolicies         *machine.DirectPolicies
	ChildOperations        *machine.ChildOperations
}

// Lifecycle owns sandbox pause/resume, rollback, release and checkpoint custody.
// Child effects keep their original services and guards; publication joins the
// original parent transaction before the same store checkpoint boundary.
type Lifecycle struct {
	store                  store.Workflow
	ctx                    context.Context
	storeWriteMu           execution.Guard
	gate                   execution.AdmissionGate
	tenantIdempotencyLocks *operation.IdempotencyLocks
	sandboxConfigLocks     *execution.KeyedLocks[string]
	sandboxLifecycleLocks  *execution.KeyedLocks[string]
	workers                *execution.Workers
	registry               *ephemeral.Registry
	proofs                 machine.ResourceProofs
	catalog                *Catalog
	identity               *operation.CommandIdentity
	admissionPolicy        *AdmissionPolicy
	activations            *Activations
	warmClaims             *WarmClaims
	provisioning           *ResourceCoordinator
	captures               *machine.Captures
	stops                  *machine.Stops
	vmReclamation          *machine.VMReclamation
	captureDiscard         *machine.CaptureDiscard
	captureCleanup         *machine.CaptureCleanup
	directPolicies         *machine.DirectPolicies
	childOperations        *machine.ChildOperations
	opts                   LifecycleOptions
	committer              *operation.Committer
}

func NewLifecycle(state *store.State, dependencies LifecycleDependencies, options LifecycleOptions) *Lifecycle {
	return &Lifecycle{
		store: store.Workflow{
			Database:       state.Database(),
			Directory:      state.Directory(),
			ManualRecovery: state.ManualRecovery(),
			Checkpoint:     state.Checkpoint,
		},
		ctx:                    dependencies.Workers.Context(),
		storeWriteMu:           dependencies.StoreWriteMu,
		gate:                   dependencies.Gate,
		tenantIdempotencyLocks: dependencies.TenantIdempotencyLocks,
		sandboxConfigLocks:     dependencies.SandboxConfigLocks,
		sandboxLifecycleLocks:  dependencies.SandboxLifecycleLocks,
		workers:                dependencies.Workers,
		registry:               dependencies.Registry,
		proofs:                 dependencies.Proofs,
		catalog:                NewCatalog(state.Database()),
		identity:               dependencies.CommandIdentity,
		admissionPolicy:        dependencies.AdmissionPolicy,
		activations:            dependencies.Activations,
		warmClaims:             dependencies.WarmClaims,
		provisioning:           dependencies.Provisioning,
		captures:               dependencies.Captures,
		stops:                  dependencies.Stops,
		vmReclamation:          dependencies.VMReclamation,
		captureDiscard:         dependencies.CaptureDiscard,
		captureCleanup:         dependencies.CaptureCleanup,
		directPolicies:         dependencies.DirectPolicies,
		childOperations:        dependencies.ChildOperations,
		opts:                   options,
		committer:              dependencies.Committer,
	}
}

func (l *Lifecycle) fault(point string) error {
	if l.opts.Fault != nil {
		return l.opts.Fault(point)
	}
	return nil
}

// resumeIfAccepted returns the operation matching the retry and schedules
// unfinished work for resumption when automatic recovery is enabled.
func (l *Lifecycle) resumeIfAccepted(ctx context.Context, principal authorization.Principal, key string, credentials operation.CommandCredentials) (operation.State, bool, error) {
	accepted, found, err := l.identity.Existing(ctx, principal, key, credentials)
	if found && err == nil && !operation.IsTerminal(accepted.Status) {
		l.dispatch(accepted.ID)
	}
	return accepted, found, err
}

func (l *Lifecycle) dispatch(id string) {
	if l.store.ManualRecovery {
		return
	}
	l.workers.Start(id, func() error {
		if handled, err := l.directPolicies.ResumePendingRetirement(l.ctx, id); handled || err != nil {
			return err
		}
		_, err := l.Resume(id)
		return err
	})
}

func (l *Lifecycle) Resume(id string) (bool, error) {
	if l.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume lifecycle", errs.ErrManualRecovery)
	}
	step, err := LoadLifecycleStep(l.ctx, l.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	unlock := l.sandboxLifecycleLocks.Lock(step.Input.Sandbox.ID)
	defer unlock()
	step, err = LoadLifecycleStep(l.ctx, l.store.Database, id)
	if err != nil {
		return true, err
	}
	return true, l.runLifecycle(step)
}

func (l *Lifecycle) runChildOperation(parent, role string) (machine.ChildOperation, error) {
	return l.childOperations.Run(parent, role, l.runResource)
}

func (l *Lifecycle) runResource(childOp machine.ChildOperation) error {
	if handled, err := l.directPolicies.ResumePendingRetirement(l.ctx, childOp.ID); handled || err != nil {
		return err
	}
	var handled bool
	var err error
	switch childOp.Kind {
	case "cold_start", "clone", "restore":
		return l.provisioning.Resume(childOp.ID)
	case "capture":
		handled, err = l.captures.Resume(childOp.ID)
	case "release":
		handled, err = l.vmReclamation.ResumeRelease(childOp.ID)
	case "discard":
		handled, err = l.vmReclamation.ResumeDiscard(childOp.ID)
	case "stop":
		handled, err = l.stops.Resume(childOp.ID)
	case "capture_discard":
		handled, err = l.captureDiscard.Resume(childOp.ID)
	case "capture_cleanup":
		handled, err = l.captureCleanup.Resume(childOp.ID)
	default:
		return fmt.Errorf("unsupported lifecycle resource kind %q", childOp.Kind)
	}
	if !handled && err == nil {
		return fmt.Errorf("lifecycle resource step missing")
	}
	return err
}

type LifecycleInput struct {
	CaptureFailures []ownership.GenerationRef `json:"capture_failures,omitempty"`
	PauseOperation  string                    `json:"pause_operation,omitempty"`
	PriorFence      string                    `json:"prior_fence,omitempty"`
	Rollback        *RollbackInput            `json:"rollback,omitempty"`
	SourceInstance  string                    `json:"source_instance"`
	CheckpointID    string                    `json:"checkpoint_id,omitempty"`
	RequestTenantID string                    `json:"request_tenant_id"`
	OwnerTenantID   string                    `json:"owner_tenant_id"`
	Command         operation.Intent          `json:"command"`
	Sandbox         ownership.Sandbox         `json:"sandbox"`
	Settings        Settings                  `json:"settings"`
	Source          ownership.GenerationRef   `json:"source"`
}

type RollbackInput struct {
	RawCaptures []ownership.GenerationRef `json:"raw_captures,omitempty"`
	Checkpoint  Checkpoint                `json:"checkpoint"`
	Source      machine.SnapshotSource    `json:"source"`
}

type LifecycleState struct {
	Phase      string `json:"phase"`
	SnapshotID string `json:"snapshot_id,omitempty"`
}

type LifecycleStep struct {
	OperationID string
	Hash        string
	Status      string
	Input       LifecycleInput
	State       LifecycleState
}

func transitionLifecycle(ctx context.Context, tx *sql.Tx, step LifecycleStep, next LifecycleState, status string) error {
	return operation.AdvancePhase(ctx, tx, operation.PhaseChange{
		OperationID:      step.OperationID,
		StepKey:          "lifecycle",
		InputHash:        step.Hash,
		PreviousStatus:   step.Status,
		PreviousPhase:    step.State.Phase,
		PreviousSnapshot: step.State.SnapshotID,
		NextStatus:       status,
		NextPhase:        next.Phase,
		NextSnapshot:     next.SnapshotID,
	})
}

func LoadLifecycleStep(ctx context.Context, database store.DBTX, id string) (LifecycleStep, error) {
	step := LifecycleStep{
		OperationID: id,
	}
	record, err := dbgen.New(database).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "lifecycle",
	})
	if err != nil {
		record = dbgen.GetStepRow{}
	}
	payload := record.Input
	action, candidate, instance := record.Action, record.CandidateResourceID, record.ExpectedInstance
	step.Hash, step.Status = record.InputHash, record.Status
	if err != nil {
		return step, err
	}
	if operation.Digest(payload) != step.Hash {
		return step, fmt.Errorf("lifecycle input checksum changed")
	}
	if err = json.Unmarshal(payload, &step.Input); err != nil {
		return step, err
	}
	step.State = LifecycleState{
		Phase:      record.Phase.String,
		SnapshotID: record.ResultSnapshotID,
	}
	if action != step.Input.Command.Action || candidate != step.Input.Sandbox.ID || instance != step.Input.Sandbox.Instance {
		return step, fmt.Errorf("lifecycle frozen identity changed")
	}
	return step, nil
}
