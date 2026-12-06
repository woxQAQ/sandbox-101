package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/guest"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

var _ sandbox.SupplyAdmitter = (*Supply)(nil)

// Backend provides host inspection, network control, and config validation for golden builds and warm refills.
type Backend interface {
	// Inspect observes the identified instance and reports uncertainty as an error.
	Inspect(ctx context.Context, resource loomtypes.Resource) (loomtypes.Observation, error)
	// SetNetworkEnabled sets the host network link state for the identified instance.
	SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error

	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loomtypes.Config) error
}

// Guest provides guest-agent cooperation needed during golden template builds and warm refills.
type Guest interface {
	// Info checks that the candidate's Workload portal answers the supported protocol.
	Info(ctx context.Context, resource loomtypes.Resource) error
	// Activate delivers sandbox identity, environment and network settings through the Admin portal.
	Activate(ctx context.Context, resource loomtypes.Resource, activation guest.Activation) error
	// PrepareTemplate requests guest quiescence before capturing a template.
	PrepareTemplate(ctx context.Context, resource loomtypes.Resource) error
	// Exec executes or replays the keyed warmup and reports its recorded outcome.
	Exec(ctx context.Context, resource loomtypes.Resource, execKey, command string) error
}

type Options struct {
	// WarmTargets is the deployment's desired unclaimed warm supply, keyed by
	// tenant and published snapshot. Reconcile and admission read the same list.
	WarmTargets []WarmTarget
	Fault       func(string) error
}

// Dependencies names the shared execution mechanisms and capabilities
// needed for template publication and warm pool production. Each service retains
// its own custody.
type Dependencies struct {
	Backend                Backend
	Guest                  Guest
	VMGuards               machine.VMGuards
	SupplyLocks            *workflow.KeyedLocks[string]
	WarmQueue              *WarmQueue
	TenantIdempotencyLocks *workflow.IdempotencyLocks
	AdmissionGate          *workflow.AdmissionGate
	Dispatcher             *workflow.Dispatcher
	Proofs                 sandbox.ResourceProofs
	Finalizer              *workflow.Finalizer
	Commands               *workflow.RetryIdentity
	Provisioning           *sandbox.Provisioner
	Captures               *sandbox.Captures
	VMReclamation          *sandbox.VMReclamation
	DirectPolicies         *machine.DirectPolicies
	ChildOperations        *machine.ChildOperations
}

// Supply owns golden-snapshot builds, warm supply, publication and failure retention.
// All effects and mutable execution mechanisms are borrowed at construction.
type Supply struct {
	store                  store.Handle
	ctx                    context.Context
	backend                Backend
	guest                  Guest
	admissionGate          *workflow.AdmissionGate
	vmLifecycleLocks       *workflow.KeyedLocks[string]
	supplyLocks            *workflow.KeyedLocks[string]
	warmPublishMu          sync.Mutex
	warmQueue              *WarmQueue
	tenantIdempotencyLocks *workflow.IdempotencyLocks
	dispatcher             *workflow.Dispatcher
	proofs                 sandbox.ResourceProofs
	commands               *workflow.RetryIdentity
	provisioning           *sandbox.Provisioner
	captures               *sandbox.Captures
	vmReclamation          *sandbox.VMReclamation
	directPolicies         *machine.DirectPolicies
	childOperations        *machine.ChildOperations
	opts                   Options
	finalizer              *workflow.Finalizer
}

func NewSupply(state *store.State, dependencies Dependencies, options Options) *Supply {
	return &Supply{
		store:                  state.Handle(),
		ctx:                    dependencies.Dispatcher.Context(),
		backend:                dependencies.Backend,
		guest:                  dependencies.Guest,
		admissionGate:          dependencies.AdmissionGate,
		vmLifecycleLocks:       dependencies.VMGuards.LifecycleLocks,
		supplyLocks:            dependencies.SupplyLocks,
		warmQueue:              dependencies.WarmQueue,
		tenantIdempotencyLocks: dependencies.TenantIdempotencyLocks,
		dispatcher:             dependencies.Dispatcher,
		proofs:                 dependencies.Proofs,
		commands:               dependencies.Commands,
		provisioning:           dependencies.Provisioning,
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
func (s *Supply) resumeIfAccepted(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, bool, error) {
	accepted, found, err := s.commands.Existing(ctx, principal, key, command)
	if found && err == nil && !workflow.IsTerminal(accepted.Status) {
		s.dispatcher.Dispatch(accepted.ID)
	}
	return accepted, found, err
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
