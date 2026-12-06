package supply

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/guest"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply/internal/dbgen"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (s *Supply) setSupplyState(step *SupplyStep, next SupplyState) error {
	if err := store.WithWriteTx(s.ctx, s.store.Database, func(tx *sql.Tx) error {
		return transitionSupply(s.ctx, tx, *step, next, "running")
	}); err != nil {
		return err
	}
	step.State = next
	step.Status = "running"
	return nil
}

func (s *Supply) supplyCandidate(step SupplyStep, source machine.ResourceStep) error {
	_, err := store.WithReadTx(s.ctx, s.store.Database, func(tx *sql.Tx) (struct{}, error) {
		current, err := LoadSupply(s.ctx, tx, step.OperationID)
		if err != nil {
			return struct{}{}, err
		}
		if !reflect.DeepEqual(current, step) {
			return struct{}{}, fmt.Errorf("supply current intent changed")
		}
		if err := s.proofs.VerifyGeneration(s.ctx, tx, source); err != nil {
			return struct{}{}, err
		}
		currentVM, err := machine.LoadVM(s.ctx, tx, source)
		if err != nil {
			return struct{}{}, err
		}
		vm, instance, ownerOperation := currentVM.Record, currentVM.Instance, currentVM.Owner
		destination, err := sandbox.LoadSandbox(s.ctx, tx, step.Input.SandboxID, step.Input.Spec.TenantID)
		if err != nil {
			return struct{}{}, err
		}
		if instance != source.State.Witness || ownerOperation != "" || !vm.Verified || !vm.AgentReady || vm.Deleting || destination.State != sandbox.StateProvisioning || destination.SourceOperation != source.OperationID || destination.Instance != instance {
			return struct{}{}, fmt.Errorf("%w: build source instance ownership changed", errs.ErrConflict)
		}
		return struct{}{}, nil
	})
	return err
}

func (s *Supply) runBuild(step SupplyStep) error {
	childOp, err := s.runChildOperation(step.OperationID, "cold")
	if err != nil {
		return err
	}
	source, err := machine.LoadResourceStep(s.ctx, s.store.Database, childOp.ID)
	if err != nil {
		return err
	}
	if step.State.Phase == "warmup_inflight" {
		return fmt.Errorf("%w: template warmup result unknown; original resource retained", errs.ErrUnknown)
	}
	if step.State.Phase == "admitted" {
		if err = s.supplyCandidate(step, source); err != nil {
			return err
		}
		if s.guest == nil {
			return fmt.Errorf("%w: guest effects unavailable", errs.ErrInvalid)
		}
		if err = s.guest.Info(s.ctx, source.Input.Resource); err != nil {
			return err
		}
		if step.Input.Spec.Warmup != "" {
			if err = s.setSupplyState(&step, SupplyState{
				Phase: "warmup_inflight",
			}); err != nil {
				return err
			}
			if err = s.fault("build_warmup_intent"); err != nil {
				return err
			}
			if err = s.guest.Exec(s.ctx, source.Input.Resource, "haven-op:"+step.OperationID+":template-warmup", step.Input.Spec.Warmup); err != nil {
				return err
			}
		}
		if err = s.setSupplyState(&step, SupplyState{
			Phase: "warmup_done",
		}); err != nil {
			return err
		}
		if err = s.fault("build_warmup_done"); err != nil {
			return err
		}
	}
	if step.State.Phase == "warmup_done" {
		if err = s.supplyCandidate(step, source); err != nil {
			return err
		}
		if err = s.backend.SetNetworkEnabled(s.ctx, source.Input.Resource, false); err != nil {
			return err
		}
		observed, err := s.backend.Inspect(s.ctx, source.Input.Resource)
		if err != nil {
			return err
		}
		if !observed.Alive || !observed.Booted || observed.Network {
			return fmt.Errorf("%w: build source network/readiness verification failed", errs.ErrConflict)
		}
		if err = s.guest.Activate(s.ctx, source.Input.Resource, guest.Activation{
			SandboxID:     "build-" + step.Input.SandboxID,
			Hostname:      "sandbox-build",
			ResetIdentity: true,
			Env:           map[string]string{},
			Network:       "none",
		}); err != nil {
			return err
		}
		if err = s.guest.PrepareTemplate(s.ctx, source.Input.Resource); err != nil {
			return err
		}
		if err = s.setSupplyState(&step, SupplyState{
			Phase: "prepared",
		}); err != nil {
			return err
		}
		if err = s.fault("build_prepared"); err != nil {
			return err
		}
	}
	if _, _, lookup := machine.LoadChildOperation(s.ctx, s.store.Database, step.OperationID, "capture"); errors.Is(lookup, sql.ErrNoRows) {
		if step.State.Phase != "prepared" {
			return fmt.Errorf("build capture outside prepared phase")
		}
		parent := &supplyAdmission{
			Parent: workflow.State{
				ID: step.OperationID,
			},
			Input: step.Input,
			Role:  "capture",
		}
		captures := s.captures
		if _, err = captures.AdmitForParent(s.ctx, machine.CaptureRequest{
			TenantID:         step.Input.Spec.TenantID,
			Key:              step.OperationID + ":capture",
			SandboxID:        step.Input.SandboxID,
			ExpectedInstance: source.State.Witness,
		}, parent); err != nil {
			return err
		}
	} else if lookup != nil {
		return lookup
	}
	captured, err := s.runChildOperation(step.OperationID, "capture")
	if err != nil {
		return err
	}
	capture, err := machine.LoadCapture(s.ctx, s.store.Database, captured.ID)
	if err != nil {
		return err
	}
	if _, _, lookup := machine.LoadChildOperation(s.ctx, s.store.Database, step.OperationID, "release"); errors.Is(lookup, sql.ErrNoRows) {
		parent := &supplyAdmission{
			Parent: workflow.State{
				ID: step.OperationID,
			},
			Input: step.Input,
			Role:  "release",
		}
		if _, err = s.vmReclamation.AdmitReleaseForParent(s.ctx, machine.ReleaseRequest{
			TenantID:  step.Input.Spec.TenantID,
			Key:       step.OperationID + ":release",
			SandboxID: step.Input.SandboxID,
		}, parent); err != nil {
			return err
		}
	} else if lookup != nil {
		return lookup
	}
	if _, err = s.runChildOperation(step.OperationID, "release"); err != nil {
		return err
	}
	if step.State.Phase != "retired" {
		if err = s.setSupplyState(&step, SupplyState{
			Phase:      "retired",
			SnapshotID: capture.Input.Snapshot.ID,
		}); err != nil {
			return err
		}
	}
	return store.WithWriteTx(s.ctx, s.store.Database, func(tx *sql.Tx) error {
		result, err := s.publishBuild(s.ctx, tx, step, capture.Input.Snapshot.ID)
		if err != nil {
			return err
		}
		if err := s.fault("template_publication_before_commit"); err != nil {
			return err
		}
		return s.finalizer.Apply(s.ctx, tx, workflow.SucceedWithResult(step.OperationID, result))
	})
}

func (s *Supply) runSupply(step SupplyStep) (runErr error) {
	defer func() {
		if runErr != nil && !errors.Is(runErr, errs.ErrInterrupted) && s.ctx.Err() == nil {
			runErr = errors.Join(runErr, s.failSupply(step))
		}
	}()
	if workflow.IsTerminal(step.Status) {
		return nil
	}
	if step.Input.Command.Action == "refill" {
		return s.runRefill(step)
	}
	if step.Input.Command.Action == "build" {
		return s.runBuild(step)
	}
	return fmt.Errorf("unsupported supply workflow")
}

func (s *Supply) failSupply(step SupplyStep) error {
	return store.WithWriteTx(s.ctx, s.store.Database, func(tx *sql.Tx) error {
		current, err := LoadSupply(s.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if workflow.IsTerminal(current.Status) {
			return nil
		}
		if current.Hash != step.Hash {
			return fmt.Errorf("supply failure input changed")
		}
		operations := workflow.NewRepositoryInTx(tx)
		pending, err := dbgen.New(tx).CountLiveResourceLinks(s.ctx, step.OperationID)
		if err != nil {
			return err
		}
		if pending != 0 {
			return nil
		}
		result, err := operations.LiveResult(s.ctx, step.OperationID)
		if err != nil {
			return err
		}
		result.Error = "supply workflow failed; owned resources retained"
		next := current.State
		next.Phase = "failed"
		next.Error = result.Error
		next.FinishedAt = time.Now().UTC()
		if err := transitionSupply(s.ctx, tx, current, next, "failed"); err != nil {
			return err
		}
		if err := store.RequireOne(dbgen.New(tx).InsertCleanupIntent(s.ctx, dbgen.InsertCleanupIntentParams{
			ID:           "supply:" + step.OperationID,
			OperationID:  step.OperationID,
			ResourceKind: "supply",
			ResourceID:   step.Input.SandboxID,
			StepKey:      "supply",
			WitnessHash:  step.Hash,
		})); err != nil {
			return err
		}
		return s.finalizer.Apply(s.ctx, tx, workflow.Fail(step.OperationID, result))
	})
}
