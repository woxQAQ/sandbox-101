package machine

import (
	"context"
	"fmt"
	"sync"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/store"
)

// Provisioning advances physical generations and completes their sandbox handoff
// within the same VM lifecycle scope.
type Provisioning struct {
	store            store.Handle
	ctx              context.Context
	storeWriteMu     *sync.Mutex
	vmLifecycleLocks *execution.KeyedLocks[string]
	proofs           ResourceProofs
	backend          ProvisionBackend
	collaborator     SandboxCollaborator

	activate   func(vmID, operationID string) error
	faultPoint func(string) error
	finalizer  *operation.Finalizer
}

type ProvisioningDependencies struct {
	Context      context.Context
	VMGuards     VMGuards
	Proofs       ResourceProofs
	Backend      ProvisionBackend
	Collaborator SandboxCollaborator

	Activate  func(vmID, operationID string) error
	Finalizer *operation.Finalizer
}

func NewProvisioning(state *store.State, dependencies ProvisioningDependencies, fault func(string) error) *Provisioning {
	c := dependencies.Collaborator
	if c.VerifyProvisionIntent == nil || c.PublishInstance == nil || c.FailActivation == nil || dependencies.Activate == nil {
		panic("haven/machine: NewProvisioning requires Collaborator provision hooks and Activate")
	}
	return &Provisioning{
		store:            state.Handle(),
		ctx:              dependencies.Context,
		storeWriteMu:     dependencies.VMGuards.StoreWriteMu,
		vmLifecycleLocks: dependencies.VMGuards.LifecycleLocks,
		proofs:           dependencies.Proofs,
		backend:          dependencies.Backend,
		collaborator:     dependencies.Collaborator,
		activate:         dependencies.Activate,
		faultPoint:       fault,
		finalizer:        dependencies.Finalizer,
	}
}

func (p *Provisioning) fault(point string) error {
	if p.faultPoint != nil {
		return p.faultPoint(point)
	}
	return nil
}

// Resume reloads the frozen operation inside its VM scope. Successful new
// and replayed generations finish activation before competing effects can enter.
func (p *Provisioning) Resume(operationID string) error {
	if err := p.available(); err != nil {
		return err
	}
	original, err := LoadResourceStep(p.ctx, p.store.Database, operationID)
	if err != nil {
		return err
	}
	return p.resumeGeneration(original.Candidate, ownership.StepInputRef{OperationID: operationID, InputHash: original.Hash})
}

// ResumeGeneration runs a parent-authorized generation under its original VM lock.
// The parent supplies the candidate and input hash it verified before dispatch.
func (p *Provisioning) ResumeGeneration(vmID string, generation ownership.StepInputRef) error {
	if err := p.available(); err != nil {
		return err
	}
	return p.resumeGeneration(vmID, generation)
}

func (p *Provisioning) available() error {
	if p.store.ManualRecovery {
		return fmt.Errorf("%w: manual recovery mode cannot resume provisioning", errs.ErrManualRecovery)
	}
	return nil
}

func (p *Provisioning) resumeGeneration(vmID string, generation ownership.StepInputRef) error {
	if vmID == "" || generation.OperationID == "" || generation.InputHash == "" {
		return fmt.Errorf("%w: incomplete provisioning generation", errs.ErrManualRecovery)
	}
	return p.vmLifecycleLocks.With(vmID, func() error {
		step, err := LoadResourceStep(p.ctx, p.store.Database, generation.OperationID)
		if err != nil {
			return err
		}
		if step.Candidate != vmID || step.Hash != generation.InputHash {
			return fmt.Errorf("%w: provisioning identity changed", errs.ErrManualRecovery)
		}
		if err := ValidateResourceStep(p.store.Directory, step); err != nil {
			return err
		}
		if step.Status == "failed" {
			return nil
		}
		if step.Status != "succeeded" {
			if err := p.advance(step); err != nil {
				return err
			}
		}
		return p.activate(step.Candidate, step.OperationID)
	})
}

func (p *Provisioning) advance(step ResourceStep) error {
	currentMachine, instance, owner, err := loadVM(p.ctx, p.store.Database, step)
	if err != nil {
		return err
	}
	if owner != step.OperationID || currentMachine.Deleting || instance != "" && !ExpectedCurrentInstance(step, instance) {
		return fmt.Errorf("resource step lost current VM ownership")
	}
	switch step.Action {
	case "clone", "restore":
		return p.runClone(step)
	case "cold_start":
		return p.runCold(step)
	default:
		return fmt.Errorf("unsupported resource action")
	}
}
