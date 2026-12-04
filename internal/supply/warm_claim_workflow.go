package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply/internal/dbgen"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (wc *WarmClaims) runWarmClaim(step WarmClaimStep) (runErr error) {
	defer func() {
		if runErr != nil && !errors.Is(runErr, errs.ErrInterrupted) && wc.ctx.Err() == nil {
			runErr = errors.Join(runErr, wc.failWarmClaim(step))
		}
	}()
	if workflow.IsTerminal(step.Status) {
		return nil
	}
	if step.State.Phase == warmSelected {
		activateErr := wc.activations.ActivateVM(step.Input.Pool.VMID, step.OperationID)
		activation, loadErr := sandbox.LoadActivation(wc.ctx, wc.store.Database, step.OperationID)
		if loadErr != nil {
			return errors.Join(activateErr, loadErr)
		}
		if activation.Status == "succeeded" {
			return nil
		}
		if activation.Status != "failed" {
			return activateErr
		}
		if err := wc.setWarmClaimPhase(&step, warmFailed); err != nil {
			return err
		}
	}
	if step.State.Phase == warmFailed {
		if _, _, loadErr := machine.LoadChildOperation(wc.ctx, wc.store.Database, step.OperationID, "warm_release"); errors.Is(loadErr, sql.ErrNoRows) {
			parent := &WarmClaimAdmission{
				ParentID: step.OperationID,
				Input:    step.Input,
				Role:     "warm_release",
			}
			if _, err := wc.vmReclamation.AdmitReleaseForParent(wc.ctx, machine.ReleaseRequest{
				TenantID:  step.Input.Pool.TenantID,
				Key:       step.OperationID + ":warm_release",
				SandboxID: step.Input.Pool.SandboxID,
			}, parent); err != nil {
				return err
			}
		} else if loadErr != nil {
			return loadErr
		}
		if _, err := wc.runChildOperation(step.OperationID, "warm_release"); err != nil {
			return err
		}
		if err := wc.setWarmClaimPhase(&step, warmRetired); err != nil {
			return err
		}
	}
	if step.State.Phase != warmRetired {
		return fmt.Errorf("unsupported warm claim phase")
	}
	if _, _, loadErr := machine.LoadChildOperation(wc.ctx, wc.store.Database, step.OperationID, "fallback"); errors.Is(loadErr, sql.ErrNoRows) {
		spec := sandbox.ProvisionSpec{
			TenantID:   step.Input.Pool.TenantID,
			Image:      step.Input.RestoreSource.Snapshot.Manifest.Config.Image,
			Shape:      step.Input.RestoreSource.Snapshot.Manifest.Config.Shape,
			SnapshotID: step.Input.Pool.SnapshotID,
		}
		manifest, err := image.LoadManifest(wc.ctx, wc.store.Database, spec.Image)
		if err != nil {
			return err
		}
		if err = image.VerifyFiles(manifest, filepath.Join(wc.store.Directory, "images", manifest.Digest[7:])); err != nil {
			return err
		}
		restoreSource := step.Input.RestoreSource
		if err = machine.VerifyRestoreSourceFiles(restoreSource); err != nil {
			return err
		}
		destination, err := sandbox.LoadSandbox(wc.ctx, wc.store.Database, step.Input.Pool.SandboxID, spec.TenantID)
		if err != nil {
			return err
		}
		request := machine.CloneRequest{
			TenantID:   spec.TenantID,
			Key:        step.OperationID + ":fallback",
			SnapshotID: spec.SnapshotID,
		}
		operationRequest := machine.NewProvisionOperationRequest(request, nil)
		parent := &WarmClaimAdmission{
			ParentID: step.OperationID,
			Input:    step.Input,
			Role:     "fallback",
		}
		birth := destination.Birth
		birth.ProvisionSource = "golden"
		if _, err = wc.provisioning.Admit(wc.ctx, sandbox.ProvisionAdmission{
			Request: sandbox.ProvisionRequest{
				TenantID:         spec.TenantID,
				Key:              request.Key,
				OperationRequest: operationRequest,
				Spec:             spec,
				Image:            manifest,
			},
			Restore: sandbox.LeasedSnapshot(restoreSource, step.OperationID, warmClaimStepKey),
			Target: &sandbox.ProvisionTarget{
				Birth:         &birth,
				Sandbox:       destination,
				SlotOperation: step.Input.Source.Input.SlotOperation,
				SlotHolder:    "claim:" + step.OperationID,
				Parent:        parent,
			},
		}); err != nil {
			return err
		}
	} else if loadErr != nil {
		return loadErr
	}
	fallback, err := wc.runChildOperation(step.OperationID, "fallback")
	if err != nil {
		return err
	}
	source, err := machine.LoadResourceStep(wc.ctx, wc.store.Database, fallback.ID)
	if err != nil {
		return err
	}
	if err = wc.seedFallbackActivation(step, source); err != nil {
		return err
	}
	return wc.activations.ActivateVM(source.Candidate, step.OperationID)
}

func retireWarmClaimLease(ctx context.Context, tx *sql.Tx, parent WarmClaimStep) error {
	return machine.ReleaseSnapshotSource(ctx, tx, machine.SourceLease{
		SnapshotID:  parent.Input.RestoreSource.Snapshot.ID,
		OperationID: parent.OperationID,
		StepKey:     warmClaimStepKey,
	})
}

func (wc *WarmClaims) failWarmClaim(step WarmClaimStep) error {
	return store.WithWriteTx(wc.ctx, wc.store.Database, func(tx *sql.Tx) error {
		current, err := LoadWarmClaimInTx(wc.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if current.Hash != step.Hash {
			return fmt.Errorf("warm failure intent changed")
		}
		if workflow.IsTerminal(current.Status) {
			return nil
		}
		known := false
		if _, status, loadErr := machine.LoadChildOperationInTx(wc.ctx, tx, step.OperationID, "fallback"); loadErr == nil {
			known = status == "failed"
		} else if !errors.Is(loadErr, sql.ErrNoRows) {
			return loadErr
		}
		activation, err := sandbox.LoadActivation(wc.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		known = known || (activation.Input.Attempt == sandbox.GoldenAttempt && activation.Status == "failed")
		if !known {
			return nil
		}
		fence, err := sandbox.LifecycleFence(wc.ctx, tx, step.Input.Pool.SandboxID)
		if err != nil {
			return err
		}
		if fence != step.OperationID {
			return nil
		}
		operations := workflow.NewInTx(tx)
		status, result, err := operations.StatusAndResult(wc.ctx, step.OperationID)
		if err != nil {
			return err
		}
		if err = transitionWarmClaim(wc.ctx, tx, current, claimFailed, "failed"); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).InsertCleanupIntent(wc.ctx, dbgen.InsertCleanupIntentParams{
			ID:           "warm_claim:" + step.OperationID,
			OperationID:  step.OperationID,
			ResourceKind: "warm_claim",
			ResourceID:   step.Input.Pool.SandboxID,
			StepKey:      warmClaimStepKey,
			WitnessHash:  step.Hash,
		})); err != nil {
			return err
		}
		if !workflow.IsTerminal(status) {
			result.Error = "warm claim fallback failed; resource responsibility retained"
			if err = wc.finalizer.Apply(wc.ctx, tx, workflow.Fail(step.OperationID, result)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (wc *WarmClaims) setWarmClaimPhase(step *WarmClaimStep, phase warmClaimPhase) error {
	if err := store.WithWriteTx(wc.ctx, wc.store.Database, func(tx *sql.Tx) error {
		return transitionWarmClaim(wc.ctx, tx, *step, phase, "running")
	}); err != nil {
		return err
	}
	step.State.Phase = phase
	step.Status = "running"
	return nil
}

func optionalID(id string) sql.NullString {
	return sql.NullString{
		String: id,
		Valid:  id != "",
	}
}

func transitionWarmClaim(ctx context.Context, query store.DBTX, step WarmClaimStep, phase warmClaimPhase, status string) error {
	return store.RequireOne(dbgen.New(query).TransitionWarmClaim(ctx, dbgen.TransitionWarmClaimParams{
		OperationID:   step.OperationID,
		InputHash:     step.Hash,
		PreviousPhase: optionalID(string(step.State.Phase)),
		NextPhase:     optionalID(string(phase)),
		NextStatus:    status,
	}))
}

func (wc *WarmClaims) seedFallbackActivation(step WarmClaimStep, source machine.ResourceStep) error {
	unlock := wc.sandboxConfigLocks.Lock(step.Input.Pool.SandboxID)
	defer unlock()
	return store.WithWriteTx(wc.ctx, wc.store.Database, func(tx *sql.Tx) error {
		latest, err := sandbox.LoadActivation(wc.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if latest.Input.Attempt == sandbox.GoldenAttempt {
			return nil
		}
		current, err := LoadWarmClaimInTx(wc.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, step) || step.State.Phase != warmRetired || latest.Status != "failed" || latest.Input.Attempt != sandbox.WarmAttempt {
			return fmt.Errorf("%w: fallback activation no longer owns warm retirement", errs.ErrConflict)
		}
		fence, err := sandbox.LifecycleFence(wc.ctx, tx, step.Input.Pool.SandboxID)
		if err != nil {
			return err
		}
		if fence != step.OperationID {
			return fmt.Errorf("%w: warm claim was superseded", errs.ErrConflict)
		}
		if source.Status != "succeeded" || source.State.Witness == "" || source.Input.SandboxID != step.Input.Pool.SandboxID || source.Input.Restore == nil || source.Input.Restore.Snapshot.ID != step.Input.RestoreSource.Snapshot.ID {
			return fmt.Errorf("fallback lacks successful frozen clone witness")
		}
		input := sandbox.ActivationInput{
			Attempt:           sandbox.GoldenAttempt,
			RequestTenantID:   step.Input.RequestTenantID,
			TenantID:          step.Input.Pool.TenantID,
			SandboxID:         step.Input.Pool.SandboxID,
			ResourceOperation: source.OperationID,
			ResourceHash:      source.Hash,
			ExpectedInstance:  source.State.Witness,
			Settings:          step.Input.Settings,
			ResetIdentity:     true,
		}
		return sandbox.InsertActivationStep(wc.ctx, tx, step.OperationID, source.Candidate, input)
	})
}
