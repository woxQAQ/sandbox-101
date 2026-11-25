package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

type VMReclamationBackend interface {
	StopBackend

	// Remove removes the stopped instance's runtime resources.
	Remove(ctx context.Context, resource loom.Resource) error
}

// VMReclamation reclaims retained successful or failed generations using their
// original funding and deletion receipts before the final transaction retires
// physical responsibility. Release and discard retain distinct frozen proofs.
type VMReclamation struct {
	store            store.Workflow
	ctx              context.Context
	storeWriteMu     execution.Guard
	vmLifecycleLocks *execution.KeyedLocks[string]
	lifetime         *execution.Lifetime
	workers          *execution.Workers
	proofs           ResourceProofs
	backend          VMReclamationBackend
	faultPoint       func(string) error
	committer        *operation.Committer
	ownership        VMReclamationOwnershipReader
	handoff          VMReclamationParticipant
	usage            VMUsageReader
}

type VMReclamationDependencies struct {
	VMGuards  VMGuards
	Lifetime  *execution.Lifetime
	Workers   *execution.Workers
	Proofs    ResourceProofs
	Backend   VMReclamationBackend
	Committer *operation.Committer
	Ownership VMReclamationOwnershipReader
	Handoff   VMReclamationParticipant
	Usage     VMUsageReader
}

func NewVMReclamation(state *store.State, dependencies VMReclamationDependencies, fault func(string) error) *VMReclamation {
	return &VMReclamation{
		store: store.Workflow{
			Database:       state.Database(),
			Directory:      state.Directory(),
			ManualRecovery: state.ManualRecovery(),
			Checkpoint:     state.Checkpoint,
		},
		ctx:              dependencies.Workers.Context(),
		storeWriteMu:     dependencies.VMGuards.StoreWriteMu,
		vmLifecycleLocks: dependencies.VMGuards.LifecycleLocks,
		lifetime:         dependencies.Lifetime,
		workers:          dependencies.Workers,
		proofs:           dependencies.Proofs,
		backend:          dependencies.Backend,
		ownership:        dependencies.Ownership,
		handoff:          dependencies.Handoff,
		usage:            dependencies.Usage,
		faultPoint:       fault,
		committer:        dependencies.Committer,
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
	return InspectStoppedGenerations(vr.ctx, vr.backend, generations)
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

// ResumeDiscard and ResumeRelease preserve their separate positions in the
// application's recovery order while sharing the original per-VM lock domain.
func (vr *VMReclamation) ResumeDiscard(id string) (bool, error) {
	if vr.
		ownership ==
		nil || vr.
		handoff ==
		nil || vr.usage == nil {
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
	if vr.
		ownership ==
		nil || vr.
		handoff ==
		nil || vr.usage == nil {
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
		currentMachine, instance, owner, err := LoadVM(vr.ctx, vr.store.Database, step)
		if err != nil {
			return err
		}
		if owner != step.OperationID || !currentMachine.Deleting || instance != "" && !ExpectedCurrentInstance(step, instance) {
			return fmt.Errorf("resource step lost current VM ownership")
		}
		return vr.runRelease(step)
	})
}

func GenerationFixedNodes(source ResourceStep) map[string]loom.FileIdentity {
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
