package sandbox

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// provisionIntent fixes the generation candidate and predecessor before any
// ownership or cost transfer. ExpectedInstance is empty for a new logical VM.
type provisionIntent struct {
	OperationID      string
	Action           string
	ExpectedInstance string
	Input            machine.ResourceInput
}

// admitProvisionIntent freezes the physical intent before the coordinator's
// sandbox and quota writes. It borrows the existing admission transaction.
func admitProvisionIntent(ctx context.Context, tx *sql.Tx, intent provisionIntent) error {
	payload := workflow.Encode(intent.Input)
	state := machine.ResourceState{
		Phase: "admitted",
	}
	return machine.InsertResourceStep(ctx, tx, machine.ResourceStepIntent{
		OperationID:      intent.OperationID,
		Action:           intent.Action,
		InputHash:        workflow.Digest(payload),
		Input:            payload,
		Progress:         workflow.Encode(state),
		CandidateVMID:    intent.Input.Resource.VMID,
		ExpectedInstance: intent.ExpectedInstance,
		ImageDigest:      intent.Input.Resource.Config.Image,
	})
}

// provisioningExec advances physical generations and completes their sandbox
// handoff within the same VM lifecycle scope.
type provisioningExec struct {
	store            store.Handle
	ctx              context.Context
	vmLifecycleLocks *workflow.KeyedLocks[string]
	proofs           ResourceProofs
	backend          provisionBackend

	activate   func(vmID, operationID string) error
	faultPoint func(string) error
	finalizer  *workflow.Finalizer
}

type provisioningExecDependencies struct {
	Context   context.Context
	VMGuards  machine.VMGuards
	Proofs    ResourceProofs
	Backend   provisionBackend
	Finalizer *workflow.Finalizer
	Activate  func(vmID, operationID string) error
}

func newProvisioningExec(state *store.State, dependencies provisioningExecDependencies, fault func(string) error) *provisioningExec {
	if dependencies.Activate == nil {
		panic("haven/sandbox: newProvisioningExec requires Activate")
	}
	ctx := dependencies.Context
	if ctx == nil {
		ctx = context.Background()
	}
	return &provisioningExec{
		store:            state.Handle(),
		ctx:              ctx,
		vmLifecycleLocks: dependencies.VMGuards.LifecycleLocks,
		proofs:           dependencies.Proofs,
		backend:          dependencies.Backend,
		activate:         dependencies.Activate,
		faultPoint:       fault,
		finalizer:        dependencies.Finalizer,
	}
}

func (p *provisioningExec) fault(point string) error {
	if p.faultPoint != nil {
		return p.faultPoint(point)
	}
	return nil
}

// Admit freezes the physical intent inside the caller's admission transaction.
func (p *provisioningExec) Admit(ctx context.Context, tx *sql.Tx, intent provisionIntent) error {
	return admitProvisionIntent(ctx, tx, intent)
}

// Resume reloads the frozen operation inside its VM scope. Successful new
// and replayed generations finish activation before competing effects can enter.
func (p *provisioningExec) Resume(operationID string) error {
	if err := p.available(); err != nil {
		return err
	}
	original, err := machine.LoadResourceStep(p.ctx, p.store.Database, operationID)
	if err != nil {
		return err
	}
	return p.resumeGeneration(original.Candidate, workflow.StepInputRef{
		OperationID: operationID,
		InputHash:   original.Hash,
	})
}

// ResumeGeneration runs a parent-authorized generation under its original VM lock.
// The parent supplies the candidate and input hash it verified before dispatch.
func (p *provisioningExec) ResumeGeneration(vmID string, generation workflow.StepInputRef) error {
	if err := p.available(); err != nil {
		return err
	}
	return p.resumeGeneration(vmID, generation)
}

func (p *provisioningExec) available() error {
	if p.store.ManualRecovery {
		return fmt.Errorf("%w: manual recovery mode cannot resume provisioning", errs.ErrManualRecovery)
	}
	return nil
}

func (p *provisioningExec) resumeGeneration(vmID string, generation workflow.StepInputRef) error {
	if vmID == "" || generation.OperationID == "" || generation.InputHash == "" {
		return fmt.Errorf("%w: incomplete provisioning generation", errs.ErrManualRecovery)
	}
	return p.vmLifecycleLocks.With(vmID, func() error {
		step, err := machine.LoadResourceStep(p.ctx, p.store.Database, generation.OperationID)
		if err != nil {
			return err
		}
		if step.Candidate != vmID || step.Hash != generation.InputHash {
			return fmt.Errorf("%w: provisioning identity changed", errs.ErrManualRecovery)
		}
		if err := machine.ValidateResourceStep(p.store.Directory, step); err != nil {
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

func (p *provisioningExec) advance(step machine.ResourceStep) error {
	currentVM, err := machine.LoadVM(p.ctx, p.store.Database, step)
	if err != nil {
		return err
	}
	currentMachine, instance, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
	if owner != step.OperationID || currentMachine.Deleting || instance != "" && !machine.ExpectedCurrentInstance(step, instance) {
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
