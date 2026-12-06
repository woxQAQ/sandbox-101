package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

type vmReclamationBackend interface {
	stopBackend

	// Remove removes the stopped instance's runtime resources.
	Remove(ctx context.Context, resource loomtypes.Resource) error
}

// VMReclamation reclaims retained successful or failed generations using their
// original funding and deletion receipts before the final transaction retires
// physical responsibility. Release and discard retain distinct frozen proofs.
type VMReclamation struct {
	store            store.Handle
	ctx              context.Context
	vmLifecycleLocks *workflow.KeyedLocks[string]
	lifetime         *workflow.Lifetime
	dispatcher       *workflow.Dispatcher
	proofs           ResourceProofs
	backend          vmReclamationBackend
	faultPoint       func(string) error
	finalizer        *workflow.Finalizer
	warmCustody      WarmPoolCustody
}

type vmReclamationDependencies struct {
	machine.VMExecution

	Lifetime    *workflow.Lifetime
	Proofs      ResourceProofs
	Backend     vmReclamationBackend
	Finalizer   *workflow.Finalizer
	WarmCustody WarmPoolCustody
}

func newVMReclamation(state *store.State, dependencies vmReclamationDependencies, fault func(string) error) *VMReclamation {
	if dependencies.WarmCustody == nil {
		panic("haven/sandbox: newVMReclamation requires WarmCustody")
	}
	return &VMReclamation{
		store:            state.Handle(),
		ctx:              dependencies.Dispatcher.Context(),
		vmLifecycleLocks: dependencies.LifecycleLocks,
		lifetime:         dependencies.Lifetime,
		dispatcher:       dependencies.Dispatcher,
		proofs:           dependencies.Proofs,
		backend:          dependencies.Backend,
		warmCustody:      dependencies.WarmCustody,
		faultPoint:       fault,
		finalizer:        dependencies.Finalizer,
	}
}

func (vr *VMReclamation) fault(point string) error {
	if vr.faultPoint != nil {
		return vr.faultPoint(point)
	}
	return nil
}

func (vr *VMReclamation) validateStep(step machine.ResourceStep) error {
	return machine.ValidateResourceStep(vr.store.Directory, step)
}

func (vr *VMReclamation) inspectStoppedGenerations(generations []machine.ResourceStep) error {
	return machine.InspectStoppedGenerations(vr.ctx, vr.backend, generations)
}

// ResumeDiscard and ResumeRelease preserve their separate positions in the
// application's recovery order while sharing the original per-VM lock domain.
func (vr *VMReclamation) ResumeDiscard(id string) (bool, error) {
	if vr.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume discard", errs.ErrManualRecovery)
	}
	step, err := LoadDiscard(vr.ctx, vr.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, vr.vmLifecycleLocks.With(step.Input.Source.Candidate, func() error {
		step, err := LoadDiscard(vr.ctx, vr.store.Database, id)
		if err != nil {
			return err
		}
		return vr.runDiscard(step)
	})
}

func (vr *VMReclamation) ResumeRelease(id string) (bool, error) {
	if vr.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume release", errs.ErrManualRecovery)
	}
	step, err := machine.LoadResourceStep(vr.ctx, vr.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if step.Action != "release" {
		return false, nil
	}
	if err = vr.validateStep(step); err != nil {
		return true, err
	}
	return true, vr.vmLifecycleLocks.With(step.Candidate, func() error {
		step, err := machine.LoadResourceStep(vr.ctx, vr.store.Database, id)
		if err != nil || workflow.IsTerminal(step.Status) {
			return err
		}
		if err = vr.validateStep(step); err != nil {
			return err
		}
		currentVM, err := machine.LoadVM(vr.ctx, vr.store.Database, step)
		if err != nil {
			return err
		}
		currentMachine, instance, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
		if owner != step.OperationID || !currentMachine.Deleting || instance != "" && !machine.ExpectedCurrentInstance(step, instance) {
			return fmt.Errorf("resource step lost current VM ownership")
		}
		return vr.runRelease(step)
	})
}
