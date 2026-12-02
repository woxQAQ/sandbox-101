package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"

	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

type WarmClaimDependencies struct {
	StoreWriteMu          *sync.Mutex
	SandboxConfigLocks    *execution.KeyedLocks[string]
	SandboxLifecycleLocks *execution.KeyedLocks[string]
	AdmissionGate         execution.AdmissionGate
	Workers               *execution.Workers
	Registry              *ephemeral.Registry
	Proofs                machine.ResourceProofs
	Finalizer             *operation.Finalizer
	Activations           *Activations
	Provisioning          *Provisioner
	VMReclamation         *machine.VMReclamation
	DirectPolicies        *machine.DirectPolicies
	ChildOperations       *machine.ChildOperations
	WarmQueue             *supply.WarmQueue
}

// WarmClaims selects original ready pool custody and owns warm activation,
// release/fallback, failure retention and supersession by sandbox release.
type WarmClaims struct {
	store                 store.Handle
	ctx                   context.Context
	storeWriteMu          *sync.Mutex
	admissionGate         execution.AdmissionGate
	sandboxConfigLocks    *execution.KeyedLocks[string]
	sandboxLifecycleLocks *execution.KeyedLocks[string]
	workers               *execution.Workers
	registry              *ephemeral.Registry
	proofs                machine.ResourceProofs
	activations           *Activations
	provisioning          *Provisioner
	vmReclamation         *machine.VMReclamation
	directPolicies        *machine.DirectPolicies
	childOperations       *machine.ChildOperations
	warmQueue             *supply.WarmQueue
	faultPoint            func(string) error
	finalizer             *operation.Finalizer
}

func NewWarmClaims(state *store.State, dependencies WarmClaimDependencies, fault func(string) error) *WarmClaims {
	return &WarmClaims{
		store:                 state.Handle(),
		ctx:                   dependencies.Workers.Context(),
		storeWriteMu:          dependencies.StoreWriteMu,
		admissionGate:         dependencies.AdmissionGate,
		sandboxConfigLocks:    dependencies.SandboxConfigLocks,
		sandboxLifecycleLocks: dependencies.SandboxLifecycleLocks,
		workers:               dependencies.Workers,
		registry:              dependencies.Registry,
		proofs:                dependencies.Proofs,
		activations:           dependencies.Activations,
		provisioning:          dependencies.Provisioning,
		vmReclamation:         dependencies.VMReclamation,
		directPolicies:        dependencies.DirectPolicies,
		childOperations:       dependencies.ChildOperations,
		warmQueue:             dependencies.WarmQueue,
		faultPoint:            fault,
		finalizer:             dependencies.Finalizer,
	}
}

func (wc *WarmClaims) fault(point string) error {
	if wc.faultPoint != nil {
		return wc.faultPoint(point)
	}
	return nil
}

// dispatch runs one warm claim in a deduplicated worker. A previous run of
// this same operation may have armed a direct policy retirement and crashed
// mid-teardown, and a pending direct_policy cleanup blocks activation
// (VerifyActivation refuses the VM), so the retirement debt is settled first
// and exclusively. Only an operation without pending retirement proceeds to
// the claim state machine; the startup/periodic reconcile routes enforce the
// same order.
func (wc *WarmClaims) dispatch(id string) {
	if wc.store.ManualRecovery {
		return
	}
	wc.workers.Start(id, func() error {
		if handled, err := wc.directPolicies.ResumePendingRetirement(wc.ctx, id); handled || err != nil {
			return err
		}
		_, err := wc.Resume(id)
		return err
	})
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
	step, err := LoadWarmClaim(wc.ctx, wc.store.Database, id)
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

type WarmClaimInput struct {
	RequestTenantID string                 `json:"request_tenant_id"`
	Command         operation.Intent       `json:"command"`
	PoolID          string                 `json:"pool_id"`
	Pool            supply.PoolReservation `json:"pool"`
	Source          machine.ResourceStep   `json:"source"`
	Settings        Settings               `json:"settings"`
	RestoreSource   machine.SnapshotSource `json:"restore"`
}

const warmClaimStepKey = "warm_claim"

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

type WarmClaimState struct {
	Phase warmClaimPhase `json:"phase"`
}

// warmClaimAnchors pin the refill and source operation identities the frozen
// claim input is rebuilt and verified from. They never change after admission.
type warmClaimAnchors struct {
	Refill string `json:"refill_operation_id"`
	Source string `json:"source_operation_id"`
}

type WarmClaimStep struct {
	OperationID string
	Hash        string
	Status      string
	Input       WarmClaimInput
	State       WarmClaimState
}

func LoadWarmClaim(ctx context.Context, query store.TransactionalDB, id string) (WarmClaimStep, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (WarmClaimStep, error) {
		return LoadWarmClaimInTx(ctx, tx, id)
	})
}

func LoadWarmClaimInTx(ctx context.Context, query *sql.Tx, id string) (WarmClaimStep, error) {
	step := WarmClaimStep{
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
	if operation.Digest(row.Activation) != row.ActivationHash {
		return step, fmt.Errorf("warm claim activation or request changed")
	}
	var activation ActivationInput
	if err = json.Unmarshal(row.Activation, &activation); err != nil {
		return step, err
	}
	parent, err := operation.NewInTx(query).LoadProjectionSource(ctx, id)
	if err != nil {
		return step, err
	}
	command := parent.Request.Command
	if command == nil || parent.Request.Resource != nil || parent.Request.Action != claimAction {
		return step, fmt.Errorf("warm claim command missing or changed")
	}
	refill, err := supply.LoadSupply(ctx, query, anchors.Refill)
	if err != nil {
		return step, fmt.Errorf("%w: missing warm refill history: %v", errs.ErrManualRecovery, err)
	}
	source, err := machine.LoadResourceStepInTx(ctx, query, anchors.Source)
	if err != nil || source.Input.Restore == nil {
		return step, fmt.Errorf("%w: missing warm resource history: %v", errs.ErrManualRecovery, err)
	}
	step.Input = WarmClaimInput{
		RequestTenantID: row.ScopeID,
		Command:         *command,
		PoolID:          refill.OperationID,
		Pool: supply.PoolReservation{
			TenantID:   refill.Input.Spec.TenantID,
			SnapshotID: refill.Input.Spec.SnapshotID,
			CreatedAt:  refill.Input.CreatedAt,
			SandboxID:  refill.Input.SandboxID,
			VMID:       source.Candidate,
			Instance:   source.State.Witness,
			Source: ownership.StepInputRef{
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
	if operation.Digest(operation.Encode(step.Input)) != step.Hash {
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

func currentSlotBudget(ctx context.Context, query *sql.Tx, record ownership.SandboxRecord, source machine.ResourceStep) (quota.SlotBudget, error) {
	if record.SlotAssignment == nil {
		if source.Input.SlotAssignment != nil {
			return quota.SlotBudget{}, fmt.Errorf("%w: current slot assignment proof missing", errs.ErrManualRecovery)
		}
		return source.Input.SlotBudget, nil
	}
	assignment := record.SlotAssignment
	claim, err := LoadWarmClaimInTx(ctx, query, assignment.OperationID)
	if err != nil {
		return quota.SlotBudget{}, err
	}
	original := claim.Input.Source
	if claim.Hash != assignment.InputHash || claim.Input.Pool.SandboxID != record.ID || claim.Input.Pool.TenantID != record.TenantID {
		return quota.SlotBudget{}, fmt.Errorf("%w: slot assignment differs from its warm claim", errs.ErrManualRecovery)
	}
	if original.OperationID != source.Input.SlotOperation || original.Hash != claim.Input.Pool.Source.InputHash {
		return quota.SlotBudget{}, fmt.Errorf("%w: slot operation differs from the selected refill source", errs.ErrManualRecovery)
	}
	if original.Status != "succeeded" || original.State.Witness == "" || original.State.Witness != claim.Input.Pool.Instance {
		return quota.SlotBudget{}, fmt.Errorf("%w: selected warm instance lacks its refill witness", errs.ErrManualRecovery)
	}
	warmBudget := quota.SlotBudget{
		Kind:  "sandbox_slot",
		Units: 0,
	}
	if original.Input.SlotBudget != warmBudget {
		return quota.SlotBudget{}, fmt.Errorf("%w: warm refill did not start with a zero-unit sandbox slot budget", errs.ErrManualRecovery)
	}
	if frozen := source.Input.SlotAssignment; frozen != nil && *frozen != *assignment {
		return quota.SlotBudget{}, fmt.Errorf("%w: frozen slot assignment differs from current assignment", errs.ErrManualRecovery)
	}
	historical, err := machine.LoadResourceStepInTx(ctx, query, original.OperationID)
	if err != nil {
		return quota.SlotBudget{}, err
	}
	if !reflect.DeepEqual(historical, original) {
		return quota.SlotBudget{}, fmt.Errorf("%w: warm slot birth history changed", errs.ErrManualRecovery)
	}
	return quota.SlotBudget{
		Kind:  "sandbox_slot",
		Units: 1,
	}, nil
}

func validateWarmSlotDestination(ctx context.Context, tx *sql.Tx, resource machine.ResourceStep) error {
	destination := resource.Input.SlotDestination
	parent, err := LoadWarmClaimInTx(ctx, tx, destination.OperationID)
	if err != nil {
		return err
	}
	if operation.IsTerminal(parent.Status) || parent.State.Phase != warmFailed || destination.Kind != "claim" || destination.ID != parent.Input.Pool.SandboxID || destination.ID != resource.Input.SandboxID || parent.Input.Source.OperationID != resource.Input.SourceOperation || parent.Input.Source.State.Witness != resource.ExpectedInstance || parent.Input.Pool.TenantID != resource.Input.TenantID {
		return fmt.Errorf("warm pending slot destination changed")
	}
	childOp, _, err := machine.LoadChildOperationInTx(ctx, tx, parent.OperationID, "warm_release")
	if err != nil {
		return err
	}
	if childOp.ID != resource.OperationID {
		return fmt.Errorf("warm retirement child changed")
	}
	activation, err := LoadActivation(ctx, tx, parent.OperationID)
	if err != nil {
		return err
	}
	if activation.Status != "failed" || activation.Input.Attempt != warmAttempt || !activation.Input.AllowFallback {
		return fmt.Errorf("warm retirement failed activation proof missing")
	}
	return nil
}

func retireSelectedPool(ctx context.Context, tx *sql.Tx, resource machine.ResourceStep) error {
	parent, err := LoadWarmClaimInTx(ctx, tx, resource.Input.SlotDestination.OperationID)
	if err != nil {
		return err
	}
	reservation, status, err := supply.LoadPoolReservationInTx(ctx, tx, parent.Input.PoolID)
	if err != nil {
		return err
	}
	if status != "selected" || !reflect.DeepEqual(reservation, parent.Input.Pool) || reservation.VMID != resource.Candidate {
		return fmt.Errorf("retired warm pool responsibility changed")
	}
	return supply.RequireWarmRetired(ctx, tx, parent.Input.PoolID)
}
