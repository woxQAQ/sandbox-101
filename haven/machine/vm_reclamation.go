package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

type VMReclamationBackend interface {
	StopBackend

	// Remove removes the stopped instance's runtime resources.
	Remove(ctx context.Context, resource loomtypes.Resource) error
}

// VMReclamation reclaims retained successful or failed generations using their
// original funding and deletion receipts before the final transaction retires
// physical responsibility. Release and discard retain distinct frozen proofs.
type VMReclamation struct {
	store            store.Handle
	ctx              context.Context
	storeWriteMu     *sync.Mutex
	vmLifecycleLocks *execution.KeyedLocks[string]
	lifetime         *execution.Lifetime
	workers          *execution.Workers
	proofs           ResourceProofs
	backend          VMReclamationBackend
	faultPoint       func(string) error
	finalizer        *operation.Finalizer
	collaborator     SandboxCollaborator

	usage SupplyUsage
}

type VMReclamationDependencies struct {
	VMExecution
	Lifetime     *execution.Lifetime
	Proofs       ResourceProofs
	Backend      VMReclamationBackend
	Finalizer    *operation.Finalizer
	Collaborator SandboxCollaborator

	Usage SupplyUsage
}

func NewVMReclamation(state *store.State, dependencies VMReclamationDependencies, fault func(string) error) *VMReclamation {
	return &VMReclamation{
		store:            state.Handle(),
		ctx:              dependencies.Workers.Context(),
		storeWriteMu:     dependencies.VMGuards.StoreWriteMu,
		vmLifecycleLocks: dependencies.VMGuards.LifecycleLocks,
		lifetime:         dependencies.Lifetime,
		workers:          dependencies.Workers,
		proofs:           dependencies.Proofs,
		backend:          dependencies.Backend,
		collaborator:     dependencies.Collaborator,

		usage:      dependencies.Usage,
		faultPoint: fault,
		finalizer:  dependencies.Finalizer,
	}
}

func (vr *VMReclamation) fault(point string) error {
	if vr.faultPoint != nil {
		return vr.faultPoint(point)
	}
	return nil
}

func (vr *VMReclamation) validateStep(step ResourceStep) error {
	return ValidateResourceStep(vr.store.Directory, step)
}

func (vr *VMReclamation) inspectStoppedGenerations(generations []ResourceStep) error {
	return inspectStoppedGenerations(vr.ctx, vr.backend, generations)
}

func (vr *VMReclamation) dispatch(id string) {
	if vr.store.ManualRecovery {
		return
	}
	vr.workers.Start(id, func() error {
		if handled, err := vr.ResumeDiscard(id); handled || err != nil {
			return err
		}
		if handled, err := vr.ResumeRelease(id); handled || err != nil {
			return err
		}
		return fmt.Errorf("VM reclamation lacks matching immutable step")
	})
}

// capabilityMissing reports whether any wired capability func is absent.
func (vr *VMReclamation) capabilityMissing() bool {
	return vr.collaborator.ReadSandbox == nil || vr.collaborator.CurrentSlotBudget == nil ||
		vr.collaborator.VerifyReleaseDestination == nil || vr.collaborator.VerifyResumeDestination == nil ||
		vr.collaborator.TerminateSandbox == nil || vr.collaborator.CompleteRelease == nil ||
		vr.collaborator.ReturnSleepSlot == nil || vr.collaborator.ReinstatePausedSandbox == nil ||
		vr.usage.VMUsers == nil
}

// ResumeDiscard and ResumeRelease preserve their separate positions in the
// application's recovery order while sharing the original per-VM lock domain.
func (vr *VMReclamation) ResumeDiscard(id string) (bool, error) {
	if vr.capabilityMissing() {
		return false, fmt.Errorf("%w: required VMReclamation capability port unavailable",

			errs.ErrManualRecovery)
	}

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
	if vr.capabilityMissing() {
		return false, fmt.Errorf("%w: required VMReclamation capability port unavailable",

			errs.ErrManualRecovery)
	}

	if vr.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume release", errs.ErrManualRecovery)
	}
	step, err := LoadResourceStep(vr.ctx, vr.store.Database, id)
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
		step, err := LoadResourceStep(vr.ctx, vr.store.Database, id)
		if err != nil || operation.IsTerminal(step.Status) {
			return err
		}
		if err = vr.validateStep(step); err != nil {
			return err
		}
		currentMachine, instance, owner, err := loadVM(vr.ctx, vr.store.Database, step)
		if err != nil {
			return err
		}
		if owner != step.OperationID || !currentMachine.Deleting || instance != "" && !ExpectedCurrentInstance(step, instance) {
			return fmt.Errorf("resource step lost current VM ownership")
		}
		return vr.runRelease(step)
	})
}

func generationFixedNodes(source ResourceStep) map[string]loom.FileIdentity {
	fixed := map[string]loom.FileIdentity{}
	r := source.Input.Resource
	if source.State.DiskIdentity != nil {
		relative, _ := filepath.Rel(r.Dir, r.Disk)
		fixed[relative] = *source.State.DiskIdentity
	}
	if proof := source.State.Materials; proof != nil {
		version, _ := filepath.Rel(r.Dir, filepath.Dir(r.RestoreDir))
		fixed[version] = proof.Version
		fixed[version+"/restore"] = proof.Restore
		for _, name := range loom.RestoreFileNames() {
			file := proof.Files[name]
			if file.Candidate == "" && name != "memory-ranges" {
				continue
			}
			relative := version + "/restore/" + name
			if name == "disk.raw" {
				relative = version + "/disk.raw"
			}
			fixed[relative] = file.Identity
		}
	}
	return fixed
}
