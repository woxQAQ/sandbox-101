package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/guest"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

type SupplyBackend interface {
	// Inspect observes the identified instance and reports uncertainty as an error.
	Inspect(ctx context.Context, resource loomtypes.Resource) (loomtypes.Observation, error)
	// SetNetworkEnabled sets the host network link state for the identified instance.
	SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error

	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loomtypes.Config) error
}

type SupplyGuest interface {
	// Info checks that the candidate's Workload portal answers the supported protocol.
	Info(ctx context.Context, resource loomtypes.Resource) error
	// Activate delivers sandbox identity, environment and network settings through the Admin portal.
	Activate(ctx context.Context, resource loomtypes.Resource, activation guest.Activation) error
	// PrepareTemplate requests guest quiescence before capturing a template.
	PrepareTemplate(ctx context.Context, resource loomtypes.Resource) error
	// Exec executes or replays the keyed warmup and reports its recorded outcome.
	Exec(ctx context.Context, resource loomtypes.Resource, execKey, command string) error
}

type SupplyOptions struct {
	Backend SupplyBackend
	Guest   SupplyGuest
	MaxWarm int
	// WarmTargets is the deployment's desired unclaimed warm supply, keyed by
	// tenant and published snapshot. Reconcile and admission read the same list.
	WarmTargets []WarmTarget
	Fault       func(string) error
}

// SupplyDependencies names the shared execution mechanisms and capabilities
// needed for template publication and warm pool production. Each service retains
// its own custody.
type SupplyDependencies struct {
	VMGuards               machine.VMGuards
	SupplyLocks            *execution.KeyedLocks[string]
	WarmQueue              *WarmQueue
	TenantIdempotencyLocks *operation.IdempotencyLocks
	AdmissionGate          execution.AdmissionGate
	Workers                *execution.Workers
	Proofs                 machine.ResourceProofs
	Finalizer              *operation.Finalizer
	Commands               *operation.RetryIdentity
	Availability           *atomic.Bool
	Provisioning           BareProvisioner
	Collaborator           machine.SandboxCollaborator
	Captures               *machine.Captures
	VMReclamation          *machine.VMReclamation
	DirectPolicies         *machine.DirectPolicies
	ChildOperations        *machine.ChildOperations
}

// Supply owns golden-snapshot builds, warm supply, publication and failure retention.
// All effects and mutable execution mechanisms are borrowed at construction.
type Supply struct {
	store                  store.Handle
	ctx                    context.Context
	storeWriteMu           *sync.Mutex
	admissionGate          execution.AdmissionGate
	vmLifecycleLocks       *execution.KeyedLocks[string]
	supplyLocks            *execution.KeyedLocks[string]
	warmQueue              *WarmQueue
	tenantIdempotencyLocks *operation.IdempotencyLocks
	workers                *execution.Workers
	proofs                 machine.ResourceProofs
	commands               *operation.RetryIdentity
	availability           *atomic.Bool
	provisioning           BareProvisioner
	collaborator           machine.SandboxCollaborator
	captures               *machine.Captures
	vmReclamation          *machine.VMReclamation
	directPolicies         *machine.DirectPolicies
	childOperations        *machine.ChildOperations
	opts                   SupplyOptions
	finalizer              *operation.Finalizer
}

func NewSupply(state *store.State, dependencies SupplyDependencies, options SupplyOptions) *Supply {
	return &Supply{
		store:                  state.Handle(),
		ctx:                    dependencies.Workers.Context(),
		storeWriteMu:           dependencies.VMGuards.StoreWriteMu,
		admissionGate:          dependencies.AdmissionGate,
		vmLifecycleLocks:       dependencies.VMGuards.LifecycleLocks,
		supplyLocks:            dependencies.SupplyLocks,
		warmQueue:              dependencies.WarmQueue,
		tenantIdempotencyLocks: dependencies.TenantIdempotencyLocks,
		workers:                dependencies.Workers,
		proofs:                 dependencies.Proofs,
		commands:               dependencies.Commands,
		availability:           dependencies.Availability,
		provisioning:           dependencies.Provisioning,
		collaborator:           dependencies.Collaborator,
		captures:               dependencies.Captures,
		vmReclamation:          dependencies.VMReclamation,
		directPolicies:         dependencies.DirectPolicies,
		childOperations:        dependencies.ChildOperations,
		opts:                   options,
		finalizer:              dependencies.Finalizer,
	}
}

func (s *Supply) fault(point string) error {
	if s.opts.Fault != nil {
		return s.opts.Fault(point)
	}
	return nil
}

// resumeIfAccepted returns the operation matching the retry and schedules
// unfinished work for resumption when automatic recovery is enabled.
func (s *Supply) resumeIfAccepted(ctx context.Context, principal authorization.Principal, key string, command operation.Intent) (operation.State, bool, error) {
	accepted, found, err := s.commands.Existing(ctx, principal, key, command)
	if found && err == nil && !operation.IsTerminal(accepted.Status) {
		s.dispatch(accepted.ID)
	}
	return accepted, found, err
}

func (s *Supply) dispatch(id string) {
	if s.store.ManualRecovery {
		return
	}
	s.workers.Start(id, func() error {
		_, err := s.Resume(id)
		return err
	})
}

func (s *Supply) Resume(id string) (bool, error) {
	if s.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume supply", errs.ErrManualRecovery)
	}
	step, err := LoadSupply(s.ctx, s.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	unlock := s.supplyLocks.Lock(step.Input.candidate())
	defer unlock()
	step, err = LoadSupply(s.ctx, s.store.Database, id)
	if err != nil {
		return true, err
	}
	return true, s.runSupply(step)
}

func (s *Supply) runChildOperation(parent, role string) (machine.ChildOperation, error) {
	return s.childOperations.Run(parent, role, s.runResource)
}

func (s *Supply) runResource(childOp machine.ChildOperation) error {
	if handled, err := s.directPolicies.ResumePendingRetirement(s.ctx, childOp.ID); handled || err != nil {
		return err
	}
	var handled bool
	var err error
	switch childOp.Kind {
	case "cold_start", "clone", "restore":
		return s.provisioning.Resume(childOp.ID)
	case "capture":
		handled, err = s.captures.Resume(childOp.ID)
	case "release":
		handled, err = s.vmReclamation.ResumeRelease(childOp.ID)
	default:
		return fmt.Errorf("unsupported supply resource kind %q", childOp.Kind)
	}
	if !handled && err == nil {
		return fmt.Errorf("supply resource step missing")
	}
	return err
}
