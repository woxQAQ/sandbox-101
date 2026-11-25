package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

func transitionWarmClaim(ctx context.Context, query store.DBTX, step WarmClaimStep, phase warmClaimPhase, status string) error {
	return store.RequireOne(dbgen.New(query).TransitionWarmClaim(ctx, dbgen.TransitionWarmClaimParams{
		OperationID:   step.OperationID,
		InputHash:     step.Hash,
		PreviousPhase: optionalID(string(step.State.Phase)),
		NextPhase:     optionalID(string(phase)),
		NextStatus:    status,
	}))
}

func (wc *WarmClaims) setWarmClaimPhase(step *WarmClaimStep, phase warmClaimPhase) error {
	if err := transitionWarmClaim(wc.ctx, wc.store.Database, *step, phase, "running"); err != nil {
		return err
	}
	step.State.Phase = phase
	step.Status = "running"
	return wc.store.Checkpoint()
}

func (wc *WarmClaims) seedFallbackActivation(step WarmClaimStep, source machine.ResourceStep) error {
	unlock := wc.sandboxConfigLocks.Lock(step.Input.Pool.SandboxID)
	defer unlock()
	wc.storeWriteMu.Lock()
	defer wc.storeWriteMu.Unlock()
	tx, err := wc.store.Database.BeginTx(wc.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	latest, err := LoadActivation(wc.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if latest.Input.Attempt == goldenAttempt {
		return nil
	}
	current, err := LoadWarmClaimInTx(wc.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, step) || step.State.Phase != warmRetired || latest.Status != "failed" || latest.Input.Attempt != warmAttempt {
		return fmt.Errorf("%w: fallback activation no longer owns warm retirement", errs.ErrConflict)
	}
	fence, err := LifecycleFence(wc.ctx, tx, step.Input.Pool.SandboxID)
	if err != nil {
		return err
	}
	if fence != step.OperationID {
		return fmt.Errorf("%w: warm claim was superseded", errs.ErrConflict)
	}
	if source.Status != "succeeded" || source.State.Witness == "" || source.Input.SandboxID != step.Input.Pool.SandboxID || source.Input.Restore == nil || source.Input.Restore.Snapshot.ID != step.Input.Restore.Snapshot.ID {
		return fmt.Errorf("fallback lacks successful frozen clone witness")
	}
	input := ActivationInput{
		Attempt:           goldenAttempt,
		RequestTenantID:   step.Input.RequestTenantID,
		TenantID:          step.Input.Pool.Template.TenantID,
		SandboxID:         step.Input.Pool.SandboxID,
		ResourceOperation: source.OperationID,
		ResourceHash:      source.Hash,
		ExpectedInstance:  source.State.Witness,
		Settings:          step.Input.Settings,
		ResetIdentity:     true,
	}
	if err = insertActivationStep(wc.ctx, tx, step.OperationID, source.Candidate, input); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return wc.store.Checkpoint()
}

func (wc *WarmClaims) runWarmClaim(step WarmClaimStep) (runErr error) {
	defer func() {
		if runErr != nil && !errors.Is(runErr, errs.ErrInterrupted) && wc.ctx.Err() == nil {
			runErr = errors.Join(runErr, wc.failWarmClaim(step))
		}
	}()
	if operation.IsTerminal(step.Status) {
		return nil
	}
	if step.State.Phase == warmSelected {
		activateErr := wc.activations.activateVM(step.Input.Pool.VMID, step.OperationID)
		activation, loadErr := LoadActivation(wc.ctx, wc.store.Database, step.OperationID)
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
				TenantID:  step.Input.Pool.Template.TenantID,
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
		template := step.Input.Pool.Template
		manifest, err := image.LoadManifest(wc.ctx, wc.store.Database, template.Config.Image)
		if err != nil {
			return err
		}
		if err = image.VerifyFiles(manifest, filepath.Join(wc.store.Directory, "images", manifest.Digest[7:])); err != nil {
			return err
		}
		source, err := wc.proofs.Snapshots().LoadSnapshotSourceForRestore(wc.ctx, wc.store.Database, template.TenantID, template.SnapshotID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(source, step.Input.Restore) {
			return fmt.Errorf("%w: frozen fallback source publication changed", errs.ErrConflict)
		}
		if err = machine.VerifyRestoreSourceFiles(source); err != nil {
			return err
		}
		destination, err := LoadSandbox(wc.ctx, wc.store.Database, step.Input.Pool.SandboxID, template.TenantID)
		if err != nil {
			return err
		}
		request := machine.CloneRequest{
			TenantID:   template.TenantID,
			Key:        step.OperationID + ":fallback",
			SnapshotID: template.SnapshotID,
		}
		operationRequest := machine.NewProvisionOperationRequest(request, nil)
		parent := &WarmClaimAdmission{
			ParentID: step.OperationID,
			Input:    step.Input,
			Role:     "fallback",
		}
		identity := destination.Identity
		identity.ProvisionSource = "golden"
		if _, err = wc.provisioning.Admit(wc.ctx, ProvisionAdmission{
			Request: supply.ProvisionRequest{
				TenantID:         template.TenantID,
				Key:              request.Key,
				OperationRequest: operationRequest,
				Template:         template,
				Image:            manifest,
				Restore:          &source,
			},
			Target: &ProvisionTarget{
				Identity:      &identity,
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
	return wc.activations.activateVM(source.Candidate, step.OperationID)
}

func RetireWarmClaimLease(ctx context.Context, tx *sql.Tx, parent WarmClaimStep) error {
	return machine.ReleaseSnapshotSource(ctx, tx, parent.Input.Pool.Template.TenantID, machine.SourceLease{
		SnapshotID:  parent.Input.Restore.Snapshot.ID,
		OperationID: parent.OperationID,
		StepKey:     warmClaimStepKey,
	})
}

// CompleteWarmClaimOnActivation transfers the selected pool responsibility in the caller's
// activation transaction. A later publication failure rolls back the handoff.
func CompleteWarmClaimOnActivation(ctx context.Context, tx *sql.Tx, activation ActivationStep) error {
	parent, err := LoadWarmClaimInTx(ctx, tx, activation.OperationID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if operation.IsTerminal(parent.Status) || parent.Input.Pool.SandboxID != activation.Input.SandboxID || parent.Input.Pool.Template.TenantID != activation.Input.TenantID {
		return fmt.Errorf("warm completion current claim changed")
	}
	switch activation.Input.Attempt {
	case warmAttempt:
		if parent.State.Phase != warmSelected || activation.Input.ResourceOperation != parent.Input.Source.OperationID || activation.Input.ExpectedInstance != parent.Input.Pool.Instance {
			return fmt.Errorf("warm completion original selection changed")
		}
		reservation, status, err := supply.LoadPoolReservation(ctx, tx, parent.Input.PoolID)
		if err != nil {
			return err
		}
		if status != "selected" || !reflect.DeepEqual(reservation, parent.Input.Pool) {
			return fmt.Errorf("warm completion pool responsibility changed")
		}
		if err = supply.RetireSelectedReservation(ctx, tx, parent.Input.PoolID, reservation); err != nil {
			return err
		}
	case goldenAttempt:
		childOp, status, err := machine.LoadChildOperationInTx(ctx, tx, parent.OperationID, "fallback")
		if err != nil {
			return err
		}
		if status != "succeeded" || parent.State.Phase != warmRetired || childOp.ID != activation.Input.ResourceOperation {
			return fmt.Errorf("fallback completion lacks original clone handoff")
		}
		released, status, err := machine.LoadChildOperationInTx(ctx, tx, parent.OperationID, "warm_release")
		if err != nil {
			return err
		}
		if status != "succeeded" {
			return fmt.Errorf("fallback completion lacks warm retirement")
		}
		retired, err := machine.LoadResourceStepInTx(ctx, tx, released.ID)
		if err != nil {
			return err
		}
		if retired.Status != "succeeded" || retired.State.Phase != "complete" || retired.Input.SourceOperation != parent.Input.Source.OperationID {
			return fmt.Errorf("fallback warm retirement receipt changed")
		}
		if err = supply.RequireRetiredWarm(ctx, tx, parent.Input.PoolID); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown warm claim activation attempt")
	}
	if err = RetireWarmClaimLease(ctx, tx, parent); err != nil {
		return err
	}
	if err = transitionWarmClaim(ctx, tx, parent, warmComplete, "succeeded"); err != nil {
		return err
	}
	resource, err := machine.LoadResourceStepInTx(ctx, tx, activation.Input.ResourceOperation)
	if err != nil {
		return err
	}
	result, err := operation.NewInTx(tx).LiveResult(ctx, parent.OperationID)
	if err != nil {
		return err
	}
	result.VMID = resource.Candidate
	result.ResourceReady = true
	return operation.NewInTx(tx).ReplaceLiveResult(ctx, parent.OperationID, result)
}

func (wc *WarmClaims) failWarmClaim(step WarmClaimStep) error {
	wc.storeWriteMu.Lock()
	defer wc.storeWriteMu.Unlock()
	tx, err := wc.store.Database.BeginTx(wc.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadWarmClaimInTx(wc.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if current.Hash != step.Hash {
		return fmt.Errorf("warm failure intent changed")
	}
	if operation.IsTerminal(current.Status) {
		return nil
	}
	known := false
	if _, status, loadErr := machine.LoadChildOperationInTx(wc.ctx, tx, step.OperationID, "fallback"); loadErr == nil {
		known = status == "failed"
	} else if !errors.Is(loadErr, sql.ErrNoRows) {
		return loadErr
	}
	activation, err := LoadActivation(wc.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	known = known || (activation.Input.Attempt == goldenAttempt && activation.Status == "failed")
	if !known {
		return nil
	}
	fence, err := LifecycleFence(wc.ctx, tx, step.Input.Pool.SandboxID)
	if err != nil {
		return err
	}
	if fence != step.OperationID {
		return nil
	}
	operations := operation.NewInTx(tx)
	status, result, err := operations.StatusAndResult(wc.ctx, step.OperationID)
	if err != nil {
		return err
	}
	if err = transitionWarmClaim(wc.ctx, tx, current, claimFailed, "failed"); err != nil {
		return err
	}
	var outcomes []operation.Outcome
	if !operation.IsTerminal(status) {
		result.Error = "warm claim fallback failed; resource responsibility retained"
		outcomes = append(outcomes, operation.Outcome{
			ID:     step.OperationID,
			Result: result,
			Failed: true,
		})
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
	if err = wc.committer.Complete(tx, outcomes...); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return wc.store.Checkpoint()
}

// RetireSupersededIn joins warm pool/lease retirement to the release transaction.
// The caller retains transaction, publication and checkpoint ownership.
func (wc *WarmClaims) RetireSupersededIn(tx *sql.Tx, release LifecycleStep) ([]operation.Outcome, error) {
	parent, err := LoadWarmClaimInTx(wc.ctx, tx, release.Input.PriorFence)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if parent.Input.Pool.SandboxID != release.Input.Sandbox.ID || parent.Input.Pool.Template.TenantID != release.Input.OwnerTenantID {
		return nil, fmt.Errorf("release superseded warm claim scope changed")
	}
	if parent.Status == "succeeded" {
		return nil, fmt.Errorf("completed warm claim retained a configuration fence")
	}
	reservation, status, err := supply.LoadPoolReservation(wc.ctx, tx, parent.Input.PoolID)
	if err == nil {
		if status != "selected" || !reflect.DeepEqual(reservation, parent.Input.Pool) || release.Input.Sandbox.VMID != reservation.VMID {
			return nil, fmt.Errorf("release superseded pool responsibility changed")
		}
		if err = supply.RetireSelectedReservation(wc.ctx, tx, parent.Input.PoolID, reservation); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err = RetireWarmClaimLease(wc.ctx, tx, parent); err != nil {
		return nil, err
	}
	operations := operation.NewInTx(tx)
	if !operation.IsTerminal(parent.Status) {
		if err = transitionWarmClaim(wc.ctx, tx, parent, warmSuperseded, "failed"); err != nil {
			return nil, err
		}
	}
	state, result, err := operations.StatusAndResult(wc.ctx, parent.OperationID)
	if err != nil {
		return nil, err
	}
	var outcomes []operation.Outcome
	if !operation.IsTerminal(state) {
		result.Error = "warm claim superseded by release"
		outcomes = append(outcomes, operation.Outcome{
			ID:     parent.OperationID,
			Result: result,
			Failed: true,
		})
	}
	if err = dbgen.New(tx).CompletePendingCleanupIfPresent(wc.ctx, dbgen.CompletePendingCleanupIfPresentParams{
		ID:           "warm_claim:" + parent.OperationID,
		OperationID:  parent.OperationID,
		ResourceKind: "warm_claim",
	}); err != nil {
		return nil, err
	}
	return outcomes, nil
}
