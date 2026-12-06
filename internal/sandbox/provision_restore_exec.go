package sandbox

import (
	"database/sql"
	"fmt"
	"path/filepath"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
)

func (p *provisioningExec) runClone(step machine.ResourceStep) error {
	if step.Input.Restore == nil || step.State.RestoreBlocked {
		return fmt.Errorf("%w: restore source missing or candidate blocked", errs.ErrManualRecovery)
	}
	if _, err := store.WithReadTx(p.ctx, p.store.Database, func(tx *sql.Tx) (struct{}, error) {
		_, _, _, err := verifyProvisionIntent(p.proofs, p.ctx, tx, step)
		return struct{}{}, err
	}); err != nil {
		return err
	}
	r := step.Input.Resource
	source := step.Input.Restore
	if err := image.VerifyFiles(step.Input.Image, r.ImageDir); err != nil {
		return err
	}
	if !step.State.BackingReady {
		observation, err := p.backend.Inspect(p.ctx, r)
		if err != nil {
			return err
		}
		if observation.Alive {
			return p.failStep(step, fmt.Errorf("%w: unproved restore candidate already in use", errs.ErrManualRecovery))
		}
		if step.State.Materials != nil && !step.State.Materials.Complete {
			return p.failStep(step, fmt.Errorf("%w: restore interrupted before material completion; original candidate retained", errs.ErrIncompatible))
		}
		if err = machine.VerifyRestoreSourceFiles(*source); err != nil {
			return p.failStep(step, err)
		}
		if step.State.Materials == nil {
			if step.State.Phase == "admitted" {
				next := step.State
				next.Phase = "restore_prepare_intent"
				if err = p.saveRestore(&step, next); err != nil {
					return err
				}
			}
			if step.State.Phase != "restore_prepare_intent" {
				return p.failStep(step, fmt.Errorf("unproved restore phase changed"))
			}
			request := storage.RestorePreparation{
				Resource:    r,
				OperationID: step.OperationID,
				Source:      source.Snapshot.Dir,
				Digests:     source.Snapshot.Manifest.Files,
			}
			var boundary *storage.RestoreBoundary
			if step.Action == "clone" {
				boundary, err = storage.PrepareClone(request)
			} else {
				boundary, err = storage.PrepareRestore(request)
			}
			if err != nil {
				return p.failStep(step, err)
			}
			defer func() {
				_ = boundary.Close()
			}()
			next := step.State
			next.Materials = machine.CopyRestoreMaterials(boundary.Materials)
			next.Phase = "restore_candidate_prepared"
			if err = p.saveRestore(&step, next); err != nil {
				return err
			}
			for _, name := range storage.RestoreFileNames() {
				if err = boundary.CopyFile(name); err != nil {
					return p.failStep(step, err)
				}
				if name == "memory-ranges" {
					continue
				}
				next = step.State
				next.Phase = "restore_candidate_copied"
				if err = p.saveRestore(&step, next); err != nil {
					return err
				}
				if err = boundary.PublishFile(name); err != nil {
					return p.failStep(step, err)
				}
				next = step.State
				next.Phase = "restore_candidate_renamed"
				if err = p.saveRestore(&step, next); err != nil {
					return err
				}
			}
			if err = boundary.SyncMaterials(); err != nil {
				return p.failStep(step, err)
			}
			next = step.State
			next.Materials = machine.CopyRestoreMaterials(boundary.Materials)
			next.Phase = "restore_candidate_synced"
			if err = p.saveRestore(&step, next); err != nil {
				return err
			}
			next = step.State
			next.Materials = machine.CopyRestoreMaterials(boundary.Materials)
			next.Materials.Complete = true
			identity := next.Materials.Files["disk.raw"].Identity
			next.DiskIdentity = &identity
			next.Phase = "restore_materials_complete"
			if err = p.saveRestore(&step, next); err != nil {
				return err
			}
		}
		if err = storage.VerifyRestoreMaterials(step.State.Materials, r, source.Snapshot.Manifest.Files, true); err != nil {
			return p.failStep(step, err)
		}
		if err = p.backend.Prepare(p.ctx, r); err != nil {
			return p.failStep(step, err)
		}
		if err = storage.VerifyRestoreMaterials(step.State.Materials, r, source.Snapshot.Manifest.Files, true); err != nil {
			return p.failStep(step, err)
		}
		if err = p.transferRestore(&step); err != nil {
			return err
		}
	}
	observation, err := p.backend.Inspect(p.ctx, r)
	if err != nil {
		return err
	}
	if observation.Alive && step.State.Phase == "restore_resources_ready" {
		return p.failStep(step, fmt.Errorf("%w: live restore candidate lacks durable launch intent", errs.ErrManualRecovery))
	}
	checkDisk := !observation.Alive && (step.State.Phase == "restore_resources_ready" || step.State.Phase == "launch_intent")
	if err = storage.VerifyRestoreMaterials(step.State.Materials, r, source.Snapshot.Manifest.Files, checkDisk); err != nil {
		return p.failStep(step, err)
	}
	if err = storage.ValidateCOWTopology(r.RestoreDir, uint64(r.Config.Shape.MemoryMiB)<<20); err != nil {
		return p.failStep(step, err)
	}
	if step.State.Phase == "restore_resources_ready" {
		if err = p.markPhase(&step, "launch_intent"); err != nil {
			return err
		}
	}
	return p.startCandidate(step, true)
}

func (p *provisioningExec) saveRestore(step *machine.ResourceStep, next machine.ResourceState) error {
	if err := store.WithWriteTx(p.ctx, p.store.Database, func(tx *sql.Tx) error {
		if _, _, _, err := verifyProvisionIntent(p.proofs, p.ctx, tx, *step); err != nil {
			return err
		}
		if err := machine.TransitionResource(p.ctx, tx, *step, next, "running"); err != nil {
			return err
		}
		if next.DiskIdentity != nil && step.State.DiskIdentity == nil {
			if err := machine.RecordVersionDisk(p.ctx, tx, step, next.DiskIdentity); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	step.State, step.Status = next, "running"
	return p.fault(next.Phase)
}

func (p *provisioningExec) transferRestore(step *machine.ResourceStep) error {
	var next machine.ResourceState
	if err := store.WithWriteTx(p.ctx, p.store.Database, func(tx *sql.Tx) error {
		if _, _, _, err := verifyProvisionIntent(p.proofs, p.ctx, tx, *step); err != nil {
			return err
		}
		if step.State.Materials == nil || !step.State.Materials.Complete || step.State.DiskIdentity == nil || step.State.BackingReady {
			return fmt.Errorf("restore handoff lacks complete original proof")
		}
		source := step.Input.Restore.Snapshot
		next = step.State
		next.BackingReady = true
		next.Phase = "restore_resources_ready"

		if err := machine.InsertBacking(
			p.ctx,
			tx,
			step.Candidate,
			step.OperationID,
			filepath.Join(step.Input.Resource.RestoreDir, "memory-ranges"),
			source.Manifest.Files["ch/memory-ranges"],
			source.ID,
		); err != nil {
			return err
		}
		// The backing row written above is the long-lived dependency; deleting this
		// step's source lease below ends the reading dependency in the same
		// transaction.
		if err := machine.ReleaseSnapshotSource(p.ctx, tx, machine.SourceLease{
			SnapshotID:  source.ID,
			OperationID: step.OperationID,
			StepKey:     step.Key,
		}); err != nil {
			return err
		}
		if err := machine.TransitionResource(p.ctx, tx, *step, next, "running"); err != nil {
			return err
		}
		return p.fault("restore_transfer_before_commit")
	}); err != nil {
		return err
	}
	step.State = next
	return p.fault(next.Phase)
}
