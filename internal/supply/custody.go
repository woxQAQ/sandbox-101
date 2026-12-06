package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply/internal/dbgen"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

var _ sandbox.WarmPoolCustody = PoolCustody{}

// PoolCustody provides stateless transactional warm-pool proof and custody
// operations executed inside the caller's SQLite transaction.
type PoolCustody struct{}

// CompleteActivationInTx transfers the selected pool responsibility in the
// caller's activation transaction. A later publication failure rolls back the handoff.
func (PoolCustody) CompleteActivationInTx(ctx context.Context, tx *sql.Tx, activation sandbox.ActivationStep) error {
	parent, err := loadWarmClaimInTx(ctx, tx, activation.OperationID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if workflow.IsTerminal(parent.Status) || parent.Input.Pool.SandboxID != activation.Input.SandboxID || parent.Input.Pool.TenantID != activation.Input.TenantID {
		return fmt.Errorf("warm completion current claim changed")
	}
	switch activation.Input.Attempt {
	case sandbox.WarmAttempt:
		if parent.State.Phase != warmSelected || activation.Input.ResourceOperation != parent.Input.Source.OperationID || activation.Input.ExpectedInstance != parent.Input.Pool.Instance {
			return fmt.Errorf("warm completion original selection changed")
		}
		reservation, status, err := LoadPoolReservationInTx(ctx, tx, parent.Input.PoolID)
		if err != nil {
			return err
		}
		if status != "selected" || !reflect.DeepEqual(reservation, parent.Input.Pool) {
			return fmt.Errorf("warm completion pool responsibility changed")
		}
		if err = RequireWarmRetired(ctx, tx, parent.Input.PoolID); err != nil {
			return err
		}
	case sandbox.GoldenAttempt:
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
		retired, err := machine.LoadResourceStep(ctx, tx, released.ID)
		if err != nil {
			return err
		}
		if retired.Status != "succeeded" || retired.State.Phase != "complete" || retired.Input.SourceOperation != parent.Input.Source.OperationID {
			return fmt.Errorf("fallback warm retirement receipt changed")
		}
		if err = RequireWarmRetired(ctx, tx, parent.Input.PoolID); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown warm claim activation attempt")
	}
	if err = retireWarmClaimLease(ctx, tx, parent); err != nil {
		return err
	}
	if err = transitionWarmClaim(ctx, tx, parent, warmComplete, "succeeded"); err != nil {
		return err
	}
	resource, err := machine.LoadResourceStep(ctx, tx, activation.Input.ResourceOperation)
	if err != nil {
		return err
	}
	result, err := workflow.NewRepositoryInTx(tx).LiveResult(ctx, parent.OperationID)
	if err != nil {
		return err
	}
	result.VMID = resource.Candidate
	result.ResourceReady = true
	return workflow.NewRepositoryInTx(tx).ReplaceLiveResult(ctx, parent.OperationID, result)
}

// RetireSupersededInTx joins warm pool and lease retirement to the release
// transaction. The caller applies the returned transition with the release outcome.
func (PoolCustody) RetireSupersededInTx(ctx context.Context, tx *sql.Tx, release sandbox.LifecycleStep) ([]workflow.Transition, error) {
	parent, err := loadWarmClaimInTx(ctx, tx, release.Input.PriorFence)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if parent.Input.Pool.SandboxID != release.Input.Sandbox.ID || parent.Input.Pool.TenantID != release.Input.OwnerTenantID {
		return nil, fmt.Errorf("release superseded warm claim scope changed")
	}
	if parent.Status == "succeeded" {
		return nil, fmt.Errorf("completed warm claim retained a configuration fence")
	}
	reservation, status, err := LoadPoolReservationInTx(ctx, tx, parent.Input.PoolID)
	if err == nil {
		if status != "selected" || !reflect.DeepEqual(reservation, parent.Input.Pool) || release.Input.Sandbox.VMID != reservation.VMID {
			return nil, fmt.Errorf("release superseded pool responsibility changed")
		}
		if err = RequireWarmRetired(ctx, tx, parent.Input.PoolID); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err = retireWarmClaimLease(ctx, tx, parent); err != nil {
		return nil, err
	}
	operations := workflow.NewRepositoryInTx(tx)
	if !workflow.IsTerminal(parent.Status) {
		if err = transitionWarmClaim(ctx, tx, parent, warmSuperseded, "failed"); err != nil {
			return nil, err
		}
	}
	state, result, err := operations.StatusAndResult(ctx, parent.OperationID)
	if err != nil {
		return nil, err
	}
	if err = dbgen.New(tx).CompletePendingCleanupIfPresent(ctx, dbgen.CompletePendingCleanupIfPresentParams{
		ID:           "warm_claim:" + parent.OperationID,
		OperationID:  parent.OperationID,
		ResourceKind: "warm_claim",
	}); err != nil {
		return nil, err
	}
	if workflow.IsTerminal(state) {
		return nil, nil
	}
	result.Error = "warm claim superseded by release"
	return []workflow.Transition{
		workflow.Fail(parent.OperationID, result),
	}, nil
}

// SlotBudgetInTx resolves the tenant slot budget for a sandbox carrying a warm
// slot assignment.
func (PoolCustody) SlotBudgetInTx(ctx context.Context, tx *sql.Tx, record sandbox.SandboxRecord, source machine.ResourceStep) (tenant.SlotBudget, error) {
	if record.SlotAssignment == nil {
		if source.Input.SlotAssignment != nil {
			return tenant.SlotBudget{}, fmt.Errorf("%w: current slot assignment proof missing", errs.ErrManualRecovery)
		}
		return source.Input.SlotBudget, nil
	}
	assignment := record.SlotAssignment
	claim, err := loadWarmClaimInTx(ctx, tx, assignment.OperationID)
	if err != nil {
		return tenant.SlotBudget{}, err
	}
	original := claim.Input.Source
	if claim.Hash != assignment.InputHash || claim.Input.Pool.SandboxID != record.ID || claim.Input.Pool.TenantID != record.TenantID {
		return tenant.SlotBudget{}, fmt.Errorf("%w: slot assignment differs from its warm claim", errs.ErrManualRecovery)
	}
	if original.OperationID != source.Input.SlotOperation || original.Hash != claim.Input.Pool.Source.InputHash {
		return tenant.SlotBudget{}, fmt.Errorf("%w: slot operation differs from the selected refill source", errs.ErrManualRecovery)
	}
	if original.Status != "succeeded" || original.State.Witness == "" || original.State.Witness != claim.Input.Pool.Instance {
		return tenant.SlotBudget{}, fmt.Errorf("%w: selected warm instance lacks its refill witness", errs.ErrManualRecovery)
	}
	warmBudget := tenant.SlotBudget{
		Kind:  "sandbox_slot",
		Units: 0,
	}
	if original.Input.SlotBudget != warmBudget {
		return tenant.SlotBudget{}, fmt.Errorf("%w: warm refill did not start with a zero-unit sandbox slot budget", errs.ErrManualRecovery)
	}
	if frozen := source.Input.SlotAssignment; frozen != nil && *frozen != *assignment {
		return tenant.SlotBudget{}, fmt.Errorf("%w: frozen slot assignment differs from current assignment", errs.ErrManualRecovery)
	}
	historical, err := machine.LoadResourceStep(ctx, tx, original.OperationID)
	if err != nil {
		return tenant.SlotBudget{}, err
	}
	if !reflect.DeepEqual(historical, original) {
		return tenant.SlotBudget{}, fmt.Errorf("%w: warm slot birth history changed", errs.ErrManualRecovery)
	}
	return tenant.SlotBudget{
		Kind:  "sandbox_slot",
		Units: 1,
	}, nil
}

// VerifyClaimDestinationInTx verifies a claim-kind slot destination during warm release.
func (PoolCustody) VerifyClaimDestinationInTx(ctx context.Context, tx *sql.Tx, source machine.ResourceStep) error {
	destination := source.Input.SlotDestination
	if destination == nil {
		return fmt.Errorf("warm pending slot destination missing")
	}
	parent, err := loadWarmClaimInTx(ctx, tx, destination.OperationID)
	if err != nil {
		return err
	}
	if workflow.IsTerminal(parent.Status) || parent.State.Phase != warmFailed || destination.Kind != "claim" || destination.ID != parent.Input.Pool.SandboxID || destination.ID != source.Input.SandboxID || parent.Input.Source.OperationID != source.Input.SourceOperation || parent.Input.Source.State.Witness != source.ExpectedInstance || parent.Input.Pool.TenantID != source.Input.TenantID {
		return fmt.Errorf("warm pending slot destination changed")
	}
	childOp, _, err := machine.LoadChildOperationInTx(ctx, tx, parent.OperationID, "warm_release")
	if err != nil {
		return err
	}
	if childOp.ID != source.OperationID {
		return fmt.Errorf("warm retirement child changed")
	}
	activation, err := sandbox.LoadActivation(ctx, tx, parent.OperationID)
	if err != nil {
		return err
	}
	if activation.Status != "failed" || activation.Input.Attempt != sandbox.WarmAttempt || !activation.Input.AllowFallback {
		return fmt.Errorf("warm retirement failed activation proof missing")
	}
	return nil
}

// RetireSelectedPoolInTx finalizes pool retirement inside a warm-release completion transaction.
func (PoolCustody) RetireSelectedPoolInTx(ctx context.Context, tx *sql.Tx, source machine.ResourceStep) error {
	if source.Input.SlotDestination == nil {
		return fmt.Errorf("retired warm pool destination missing")
	}
	parent, err := loadWarmClaimInTx(ctx, tx, source.Input.SlotDestination.OperationID)
	if err != nil {
		return err
	}
	reservation, status, err := LoadPoolReservationInTx(ctx, tx, parent.Input.PoolID)
	if err != nil {
		return err
	}
	if status != "selected" || !reflect.DeepEqual(reservation, parent.Input.Pool) || reservation.VMID != source.Candidate {
		return fmt.Errorf("retired warm pool responsibility changed")
	}
	return RequireWarmRetired(ctx, tx, parent.Input.PoolID)
}

// VMUsers counts unclaimed warm-pool entries still referencing vmID.
func (PoolCustody) VMUsers(ctx context.Context, db store.DBTX, vmID string) (int64, error) {
	return dbgen.New(db).CountWarmVM(ctx, vmID)
}
