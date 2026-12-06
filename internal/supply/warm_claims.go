package supply

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply/internal/dbgen"
	"github.com/woxQAQ/haven/internal/workflow"
)

var _ sandbox.WarmClaimer = (*WarmClaims)(nil)

type WarmClaimDependencies struct {
	sandbox.Shared

	Proofs        sandbox.ResourceProofs
	Activations   *sandbox.Activations
	Provisioning  *sandbox.Provisioner
	VMReclamation *sandbox.VMReclamation
	WarmQueue     *WarmQueue
}

// WarmClaims selects original ready pool custody and owns warm activation,
// release/fallback, failure retention and supersession by sandbox release.
type WarmClaims struct {
	store                 store.Handle
	ctx                   context.Context
	admissionGate         *workflow.AdmissionGate
	sandboxConfigLocks    *workflow.KeyedLocks[string]
	sandboxLifecycleLocks *workflow.KeyedLocks[string]
	dispatcher            *workflow.Dispatcher
	proofs                sandbox.ResourceProofs
	activations           *sandbox.Activations
	provisioning          *sandbox.Provisioner
	vmReclamation         *sandbox.VMReclamation
	directPolicies        *machine.DirectPolicies
	childOperations       *machine.ChildOperations
	warmQueue             *WarmQueue
	faultPoint            func(string) error
	finalizer             *workflow.Finalizer
}

// WarmClaimOptions configures optional test fault injection for WarmClaims.
type WarmClaimOptions struct {
	Fault func(string) error
}

func NewWarmClaims(state *store.State, dependencies WarmClaimDependencies, options WarmClaimOptions) *WarmClaims {
	rt := dependencies.Runtime
	return &WarmClaims{
		store:                 state.Handle(),
		ctx:                   rt.Lifetime.Context(),
		admissionGate:         rt.AdmissionGate,
		sandboxConfigLocks:    dependencies.SandboxConfigLocks,
		sandboxLifecycleLocks: dependencies.SandboxLifecycleLocks,
		dispatcher:            rt.Dispatcher,
		proofs:                dependencies.Proofs,
		activations:           dependencies.Activations,
		provisioning:          dependencies.Provisioning,
		vmReclamation:         dependencies.VMReclamation,
		directPolicies:        dependencies.DirectPolicies,
		childOperations:       dependencies.ChildOperations,
		warmQueue:             dependencies.WarmQueue,
		faultPoint:            options.Fault,
		finalizer:             rt.Finalizer,
	}
}

func (wc *WarmClaims) fault(point string) error {
	if wc.faultPoint != nil {
		return wc.faultPoint(point)
	}
	return nil
}

func (wc *WarmClaims) Resume(id string) (bool, error) {
	if wc.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume warm claim", errs.ErrManualRecovery)
	}
	sandboxID, err := dbgen.New(wc.store.Database).GetWarmClaimSandboxID(wc.ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	unlock := wc.sandboxLifecycleLocks.Lock(sandboxID)
	defer unlock()
	step, err := loadWarmClaim(wc.ctx, wc.store.Database, id)
	if err != nil {
		return true, err
	}
	if step.Input.Pool.SandboxID != sandboxID {
		return true, fmt.Errorf("%w: warm claim sandbox changed while acquiring lifecycle lock", errs.ErrManualRecovery)
	}
	return true, wc.runWarmClaim(step)
}

func (wc *WarmClaims) runChildOperation(parent, role string) (machine.ChildOperation, error) {
	return wc.childOperations.Run(parent, role, wc.runResource)
}

func (wc *WarmClaims) runResource(childOp machine.ChildOperation) error {
	// Linked child operations follow the dispatch rule: settle a pending
	// direct policy retirement before resuming the child workflow.
	if handled, err := wc.directPolicies.ResumePendingRetirement(wc.ctx, childOp.ID); handled || err != nil {
		return err
	}
	switch childOp.Kind {
	case "clone":
		return wc.provisioning.Resume(childOp.ID)
	case "release":
		handled, err := wc.vmReclamation.ResumeRelease(childOp.ID)
		if !handled && err == nil {
			return fmt.Errorf("warm release step missing")
		}
		return err
	default:
		return fmt.Errorf("unsupported warm claim resource kind %q", childOp.Kind)
	}
}

type warmClaimInput struct {
	RequestTenantID string                 `json:"request_tenant_id"`
	Command         workflow.Intent        `json:"command"`
	PoolID          string                 `json:"pool_id"`
	Pool            PoolReservation        `json:"pool"`
	Source          machine.ResourceStep   `json:"source"`
	Settings        sandbox.Settings       `json:"settings"`
	RestoreSource   machine.SnapshotSource `json:"restore"`
}

const (
	claimAction      = "claim"
	warmClaimStepKey = "warm_claim"
)

type warmClaimPhase string

const (
	// warmSelected: we hold the selected warm member and are activating
	// the frozen warm VM.
	warmSelected warmClaimPhase = "selected"
	// warmFailed: the warm activation failed; we still hold the pool custody
	// until the warm_release child retires it.
	warmFailed warmClaimPhase = "warm_failed"
	// warmRetired: the warm_release child has retired the selected pool
	// custody, so we no longer own the warm VM or its slot. This is the
	// responsibility handoff's point of no return: the fallback clone from
	// the frozen golden snapshot source is the only remaining way to fulfill
	// the claim, and a resume replays the fallback instead of re-touching
	// retired warm state.
	warmRetired warmClaimPhase = "warm_retired"
	// warmComplete: an activation receipt (warm or golden) transferred the
	// resource responsibility and ended the claim successfully.
	warmComplete warmClaimPhase = "complete"
	// claimFailed: the fallback failed; we retain the resource responsibility
	// and register a cleanup intent instead of releasing unknown state.
	claimFailed warmClaimPhase = "failed"
	// warmSuperseded: the sandbox release overtook the claim and retired the
	// warm custody in its own transaction.
	warmSuperseded warmClaimPhase = "superseded"
)

type warmClaimState struct {
	Phase warmClaimPhase `json:"phase"`
}

// warmClaimAnchors pin the refill and source operation identities the frozen
// claim input is rebuilt and verified from. They never change after admission.
type warmClaimAnchors struct {
	Refill string `json:"refill_operation_id"`
	Source string `json:"source_operation_id"`
}

type warmClaimStep struct {
	OperationID string
	Hash        string
	Status      string
	Input       warmClaimInput
	State       warmClaimState
}

// ValidateWarmClaim verifies the frozen input checksum and phase invariants of a warm-claim step.
func ValidateWarmClaim(ctx context.Context, query store.TransactionalDB, id string) error {
	_, err := loadWarmClaim(ctx, query, id)
	return err
}

// ValidateWarmClaimInTx verifies a warm-claim step in the caller's transaction.
func ValidateWarmClaimInTx(ctx context.Context, query *sql.Tx, id string) error {
	_, err := loadWarmClaimInTx(ctx, query, id)
	return err
}

// VerifyWarmClaimLeaseInTx verifies that a warm-claim step's frozen restore source matches snapshotID.
func VerifyWarmClaimLeaseInTx(ctx context.Context, tx *sql.Tx, operationID, snapshotID string) error {
	source, err := loadWarmClaimInTx(ctx, tx, operationID)
	if err != nil {
		return err
	}
	if source.Input.RestoreSource.Snapshot.ID != snapshotID {
		return fmt.Errorf("warm source lease mismatch")
	}
	return nil
}

func loadWarmClaim(ctx context.Context, query store.TransactionalDB, id string) (warmClaimStep, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (warmClaimStep, error) {
		return loadWarmClaimInTx(ctx, tx, id)
	})
}

func loadWarmClaimInTx(ctx context.Context, query *sql.Tx, id string) (warmClaimStep, error) {
	step := warmClaimStep{
		OperationID: id,
	}
	record, err := dbgen.New(query).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     warmClaimStepKey,
	})
	if err != nil {
		return step, err
	}
	row, err := dbgen.New(query).GetWarmClaimInputs(ctx, id)
	if err != nil {
		return step, fmt.Errorf("%w: missing frozen warm claim inputs: %v", errs.ErrManualRecovery, err)
	}
	anchors, present, err := store.UnmarshalDoc[warmClaimAnchors](row.Progress)
	if err != nil || !present {
		return step, fmt.Errorf("%w: missing frozen warm claim anchors", errs.ErrManualRecovery)
	}
	if record.SourceOperationID != anchors.Refill {
		return step, fmt.Errorf("%w: warm claim refill anchor changed", errs.ErrManualRecovery)
	}
	if workflow.Digest(row.Activation) != row.ActivationHash {
		return step, fmt.Errorf("warm claim activation or request changed")
	}
	var activation sandbox.ActivationInput
	if err = json.Unmarshal(row.Activation, &activation); err != nil {
		return step, err
	}
	parent, err := workflow.NewRepositoryInTx(query).LoadProjectionSource(ctx, id)
	if err != nil {
		return step, err
	}
	command := parent.Request.Command
	if command == nil || parent.Request.Resource != nil || parent.Request.Action != claimAction {
		return step, fmt.Errorf("warm claim command missing or changed")
	}
	refill, err := LoadSupply(ctx, query, anchors.Refill)
	if err != nil {
		return step, fmt.Errorf("%w: missing warm refill history: %v", errs.ErrManualRecovery, err)
	}
	source, err := machine.LoadResourceStep(ctx, query, anchors.Source)
	if err != nil || source.Input.Restore == nil {
		return step, fmt.Errorf("%w: missing warm resource history: %v", errs.ErrManualRecovery, err)
	}
	step.Input = warmClaimInput{
		RequestTenantID: row.ScopeID,
		Command:         *command,
		PoolID:          refill.OperationID,
		Pool: PoolReservation{
			TenantID:   refill.Input.Spec.TenantID,
			SnapshotID: refill.Input.Spec.SnapshotID,
			CreatedAt:  refill.Input.CreatedAt,
			SandboxID:  refill.Input.SandboxID,
			VMID:       source.Candidate,
			Instance:   source.State.Witness,
			Source: workflow.StepInputRef{
				OperationID: source.OperationID,
				InputHash:   source.Hash,
			},
		},
		Source:        source,
		Settings:      activation.Settings,
		RestoreSource: *source.Input.Restore,
	}
	step.Hash, step.Status = record.InputHash, record.Status
	step.State.Phase = warmClaimPhase(record.Phase.String)
	if workflow.Digest(workflow.Encode(step.Input)) != step.Hash {
		return step, fmt.Errorf("warm claim checksum changed")
	}
	switch step.State.Phase {
	case warmSelected, warmFailed, warmRetired, warmComplete, claimFailed, warmSuperseded:
	default:
		return step, fmt.Errorf("warm claim phase is unsupported")
	}
	if record.Action != claimAction || command.Action != claimAction || record.CandidateResourceID != refill.Input.SandboxID || record.ExpectedInstance != source.State.Witness || activation.ExpectedInstance != source.State.Witness || activation.ResourceHash != source.Hash || activation.ResourceOperation != source.OperationID {
		return step, fmt.Errorf("warm claim frozen resource identity changed")
	}
	return step, nil
}
