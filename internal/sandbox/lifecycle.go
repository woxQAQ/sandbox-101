package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/ephemeral"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

type LifecycleBackend interface {
	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loomtypes.Config) error
}

type LifecycleOptions struct {
	Backend   LifecycleBackend
	MaxTTL    time.Duration
	PausedTTL time.Duration
	Fault     func(string) error
}

type LifecycleDependencies struct {
	Shared

	Proofs         ResourceProofs
	Activations    *Activations
	WarmCustody    WarmPoolCustody
	Provisioning   *Provisioner
	Captures       *Captures
	Stops          *Stops
	VMReclamation  *VMReclamation
	CaptureDiscard *CaptureDiscard
	CaptureCleanup *CaptureCleanup
}

// Lifecycle owns sandbox pause/resume, rollback, release and checkpoint custody.
// Child effects keep their original services and guards; publication joins the
// original parent transaction.
type Lifecycle struct {
	store                  store.Handle
	ctx                    context.Context
	admissionGate          workflow.AdmissionGate
	tenantIdempotencyLocks *workflow.IdempotencyLocks
	sandboxConfigLocks     *workflow.KeyedLocks[string]
	sandboxLifecycleLocks  *workflow.KeyedLocks[string]
	dispatcher             *workflow.Dispatcher
	registry               *ephemeral.Registry
	proofs                 ResourceProofs
	catalog                *Catalog
	identity               *workflow.RetryIdentity
	admissionPolicy        *AdmissionPolicy
	activations            *Activations
	warmCustody            WarmPoolCustody
	provisioning           *Provisioner
	captures               *Captures
	stops                  *Stops
	vmReclamation          *VMReclamation
	captureDiscard         *CaptureDiscard
	captureCleanup         *CaptureCleanup
	directPolicies         *machine.DirectPolicies
	childOperations        *machine.ChildOperations
	opts                   LifecycleOptions
	finalizer              *workflow.Finalizer
}

func NewLifecycle(state *store.State, dependencies LifecycleDependencies, options LifecycleOptions) *Lifecycle {
	rt := dependencies.Runtime
	warmCustody := dependencies.WarmCustody
	if warmCustody == nil && dependencies.Activations != nil {
		warmCustody = dependencies.Activations.warmCustody
	}
	return &Lifecycle{
		store:                  state.Handle(),
		ctx:                    rt.Lifetime.Context(),
		admissionGate:          rt.AdmissionGate,
		tenantIdempotencyLocks: dependencies.TenantIdempotencyLocks,
		sandboxConfigLocks:     dependencies.SandboxConfigLocks,
		sandboxLifecycleLocks:  dependencies.SandboxLifecycleLocks,
		dispatcher:             rt.Dispatcher,
		registry:               dependencies.Registry,
		proofs:                 dependencies.Proofs,
		catalog:                NewCatalog(state.Database()),
		identity:               rt.RetryIdentity,
		admissionPolicy:        dependencies.AdmissionPolicy,
		activations:            dependencies.Activations,
		warmCustody:            warmCustody,
		provisioning:           dependencies.Provisioning,
		captures:               dependencies.Captures,
		stops:                  dependencies.Stops,
		vmReclamation:          dependencies.VMReclamation,
		captureDiscard:         dependencies.CaptureDiscard,
		captureCleanup:         dependencies.CaptureCleanup,
		directPolicies:         dependencies.DirectPolicies,
		childOperations:        dependencies.ChildOperations,
		opts:                   options,
		finalizer:              rt.Finalizer,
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
func (l *Lifecycle) resumeIfAccepted(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, bool, error) {
	accepted, found, err := l.identity.Existing(ctx, principal, key, command)
	if found && err == nil && !workflow.IsTerminal(accepted.Status) {
		l.dispatcher.Dispatch(accepted.ID)
	}
	return accepted, found, err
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
	CaptureFailures []workflow.StepInputRef `json:"capture_failures,omitempty"`
	PauseOperation  string                  `json:"pause_operation,omitempty"`
	PriorFence      string                  `json:"prior_fence,omitempty"`
	Rollback        *RollbackInput          `json:"rollback,omitempty"`
	SourceInstance  string                  `json:"source_instance"`
	CheckpointID    string                  `json:"checkpoint_id,omitempty"`
	RequestTenantID string                  `json:"request_tenant_id"`
	OwnerTenantID   string                  `json:"owner_tenant_id"`
	Command         workflow.Intent         `json:"command"`
	Sandbox         SandboxRecord           `json:"sandbox"`
	Settings        Settings                `json:"settings"`
	Source          workflow.StepInputRef   `json:"source"`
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
	return workflow.AdvancePhase(ctx, tx, workflow.PhaseChange{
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
		return step, err
	}
	step.Hash, step.Status = record.InputHash, record.Status
	if workflow.Digest(record.Input) != step.Hash {
		return step, fmt.Errorf("lifecycle input checksum changed")
	}
	if err = json.Unmarshal(record.Input, &step.Input); err != nil {
		return step, err
	}
	step.State = LifecycleState{
		Phase:      record.Phase.String,
		SnapshotID: record.ResultSnapshotID,
	}
	if record.Action != step.Input.Command.Action || record.CandidateResourceID != step.Input.Sandbox.ID || record.ExpectedInstance != step.Input.Sandbox.Instance {
		return step, fmt.Errorf("lifecycle frozen identity changed")
	}
	return step, nil
}
