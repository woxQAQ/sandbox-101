package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

type DiscardRequest struct {
	TenantID          string `json:"tenant_id"`
	Key               string `json:"key"`
	SandboxID         string `json:"sandbox_id"`
	FailedOperationID string `json:"failed_operation_id"`
	ExpectedInstance  string `json:"expected_instance"`
}

func (r DiscardRequest) operationRequest() workflow.Request {
	return workflow.Request{
		Action: "discard",
		Resource: &workflow.ResourceRequest{
			TenantID:          r.TenantID,
			Key:               r.Key,
			SandboxID:         r.SandboxID,
			ExpectedInstance:  r.ExpectedInstance,
			SourceOperationID: r.FailedOperationID,
		},
	}
}

// DiscardInput freezes a failed intent, not a synthesized success witness.
// CurrentInstance can remain empty for a candidate that never reached launch.
type DiscardInput struct {
	Request         DiscardRequest       `json:"request"`
	Source          machine.ResourceStep `json:"source"`
	CurrentInstance string               `json:"current_instance"`
}

type DiscardState struct {
	Phase string `json:"phase"`
}

type DiscardStep struct {
	OperationID string
	Hash        string
	Status      string
	Input       DiscardInput
	State       DiscardState
}

func (step DiscardStep) SourceVMID() string {
	return step.Input.Source.Candidate
}

func LoadDiscard(ctx context.Context, query store.DBTX, operationID string) (DiscardStep, error) {
	step := DiscardStep{
		OperationID: operationID,
	}
	record, err := dbgen.New(query).GetStep(ctx, dbgen.GetStepParams{
		OperationID: operationID,
		StepKey:     "discard",
	})
	if err != nil {
		record = dbgen.GetStepRow{}
	}
	input := record.Input
	action, candidate, expected := record.Action, record.CandidateResourceID, record.ExpectedInstance
	step.Hash, step.Status = record.InputHash, record.Status
	if err != nil {
		return step, err
	}
	if workflow.Digest(input) != step.Hash {
		return step, fmt.Errorf("discard input checksum changed")
	}
	if err = json.Unmarshal(input, &step.Input); err != nil {
		return step, err
	}
	step.State.Phase = record.Phase.String
	if action != "discard" || candidate != step.Input.Source.Candidate || expected != step.Input.Request.ExpectedInstance {
		return step, fmt.Errorf("discard identity changed")
	}
	return step, nil
}

// AdmitDiscard is an explicit sandbox-scoped cleanup of one fixed failed intent.
// It never upgrades that failure to a successful generation or invents a witness.
func (vr *VMReclamation) AdmitDiscard(ctx context.Context, request DiscardRequest) (workflow.State, error) {
	return vr.AdmitDiscardForParent(ctx, request, nil)
}

func (vr *VMReclamation) AdmitDiscardForParent(ctx context.Context, request DiscardRequest, parent machine.ResourceParent) (workflow.State, error) {
	var empty workflow.State
	if request.TenantID == "" || request.SandboxID == "" || request.Key == "" || len(request.Key) > 256 || !storage.ValidResourceID(request.FailedOperationID, "op-") || !storage.ValidResourceID(request.ExpectedInstance, "run-") {
		return empty, fmt.Errorf("%w: discard requires sandbox, failed operation, candidate instance and key", errs.ErrInvalid)
	}
	frozen := request.operationRequest()
	var accepted, conflictState workflow.State
	replayed := false
	err := store.WithWriteTxIf(ctx, vr.store.Database, func() error {
		if vr.lifetime.Closing() || vr.store.ManualRecovery {
			return fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
		}
		return nil
	}, func(tx *sql.Tx) error {
		operations := workflow.NewRepositoryInTx(tx)
		if existing, found, err := operations.FindByIdempotencyKey(ctx, workflow.Scope{
			Kind: "tenant",
			ID:   request.TenantID,
		}, request.Key, frozen); found || err != nil {
			if err != nil {
				conflictState = existing
				return err
			}
			accepted = existing
			replayed = true
			return nil
		}
		record, err := LoadSandbox(ctx, tx, request.SandboxID, request.TenantID)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: sandbox not found", errs.ErrNotFound)
		}
		if err != nil {
			return err
		}
		if err = machine.AllocationCleanupFence(ctx, tx, record.VMID, parent); err != nil {
			return err
		}
		if record.State == "terminated" {
			return fmt.Errorf("%w: reuse the admitted discard key", errs.ErrConflict)
		}
		if record.SourceOperation != request.FailedOperationID || record.OperationID != request.FailedOperationID || record.Instance != "" {
			return fmt.Errorf("%w: discard source differs from original undelivered sandbox", errs.ErrConflict)
		}
		source, err := machine.LoadResourceStep(ctx, tx, request.FailedOperationID)
		if err != nil {
			return err
		}
		currentVM, err := machine.LoadVM(ctx, tx, source)
		if err != nil {
			return err
		}
		currentMachine, current, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
		if owner != source.OperationID || currentMachine.Deleting || currentMachine.Verified || currentMachine.AgentReady || source.Candidate != record.VMID || current != "" && !machine.ExpectedCurrentInstance(source, current) {
			return fmt.Errorf("%w: discard candidate no longer belongs to failed intent", errs.ErrManualRecovery)
		}
		input := DiscardInput{
			Request:         request,
			Source:          source,
			CurrentInstance: current,
		}
		if _, err = vr.discardSource(ctx, tx, input); err != nil {
			return err
		}
		if _, err = vr.proofs.GenerationHistory(ctx, tx, source); err != nil {
			return err
		}
		state := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SandboxID: record.ID,
				VMID:      source.Candidate,
			},
		}
		if err = machine.AdmitResourceParent(ctx, tx, parent, machine.ResourceAdmission{
			Child:     state,
			Kind:      "discard",
			Candidate: source.Candidate,
			Request:   frozen,
		}); err != nil {
			return err
		}
		payload := workflow.Encode(input)
		if err = operations.RecordAdmission(ctx, workflow.Admission{
			ID:        state.ID,
			ScopeKind: "tenant",
			ScopeID:   request.TenantID,
			Key:       request.Key,
			Request:   frozen,
			Result:    state.Result,
		}); err != nil {
			return err
		}
		if err = workflow.InsertPhaseStep(ctx, tx, workflow.PhaseIntent{
			OperationID:         state.ID,
			StepKey:             "discard",
			Action:              "discard",
			Input:               payload,
			CandidateResourceID: source.Candidate,
			ExpectedInstance:    request.ExpectedInstance,
			ImageDigest:         source.Input.Resource.Config.Image,
			Status:              "pending",
			Phase:               "admitted",
		}); err != nil {
			return err
		}
		if err = machine.InsertCleanupIntent(ctx, tx, machine.CleanupIntent{
			ID:           "discard:" + state.ID,
			ResourceKind: "vm",
			ResourceID:   source.Candidate,
			WitnessHash:  workflow.Digest(payload),
			OperationID:  state.ID,
			StepKey:      "discard",
		}); err != nil {
			return err
		}
		if err = machine.TransferBlockedCleanupResource(ctx, tx, "blocked:"+source.OperationID, source.OperationID, "vm", source.Candidate); err != nil {
			return err
		}
		if err = machine.TransferOwnership(ctx, tx, source.Candidate, current, source.OperationID, state.ID); err != nil {
			return err
		}
		if err = terminateSandbox(ctx, tx, record, state.ID, request.TenantID); err != nil {
			return err
		}
		// The blocked source cleanup, the sandbox tombstone and the VM claim above are
		// the handoff: the failed step's pending budget, the slot and every ancestor
		// disk are held by this discard step from here on.
		step, err := LoadDiscard(ctx, tx, state.ID)
		if err != nil {
			return err
		}
		if _, err = vr.discardProof(ctx, tx, step); err != nil {
			return fmt.Errorf("discard handoff: %w", err)
		}
		if err = vr.fault("discard_admission_before_commit"); err != nil {
			return err
		}
		accepted = state
		return nil
	})
	if err != nil {
		return conflictState, err
	}
	if replayed {
		if !workflow.IsTerminal(accepted.Status) {
			vr.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	if err = vr.fault("discard_admitted"); err != nil {
		return accepted, err
	}
	vr.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}

func (vr *VMReclamation) discardSource(ctx context.Context, tx *sql.Tx, input DiscardInput) (machine.VMRecord, error) {
	var currentMachine machine.VMRecord
	source, request := input.Source, input.Request
	if err := vr.validateStep(source); err != nil {
		return currentMachine, err
	}
	if (source.Action != "cold_start" && source.Action != "clone" && source.Action != "restore") || source.Status != "failed" || source.State.Witness != "" || (source.Input.Restore != nil && !source.State.RestoreBlocked) || source.OperationID != request.FailedOperationID || source.Input.SandboxID != request.SandboxID || source.Input.TenantID != request.TenantID || source.Input.Resource.Instance != request.ExpectedInstance || (input.CurrentInstance != "" && !machine.ExpectedCurrentInstance(source, input.CurrentInstance)) {
		return currentMachine, fmt.Errorf("discard requires frozen failed generation intent")
	}
	historical, err := machine.LoadResourceStep(ctx, tx, source.OperationID)
	if err != nil {
		return currentMachine, err
	}
	if !reflect.DeepEqual(historical, source) {
		return currentMachine, fmt.Errorf("discard failed history changed")
	}
	if source.Input.FailureSlotDestination != nil {
		parent, err := verifyResumeDestination(vr.ctx, tx, source.Input.FailureSlotDestination)
		if err != nil {
			return currentMachine, err
		}
		childOp, _, err := machine.LoadChildOperationInTx(ctx, tx, parent.OperationID, "clone")
		if err != nil {
			return currentMachine, err
		}
		if childOp.ID != source.OperationID || parent.Input.OwnerTenantID != source.Input.TenantID || parent.Input.Sandbox.ID != source.Input.SandboxID {
			return currentMachine, fmt.Errorf("discard resume slot source changed")
		}
	}
	projection, err := workflow.NewRepositoryInTx(tx).LoadProjectionSource(ctx, source.OperationID)
	if err != nil {
		return currentMachine, err
	}
	status, kind, tenantID := projection.Status, projection.ScopeKind, projection.ScopeID
	result, originalRequest := projection.Result, projection.Request
	if status != "failed" || kind != "tenant" || tenantID != request.TenantID || result.VMID != source.Candidate || result.SandboxID != request.SandboxID || result.ResourceReady {
		return currentMachine, fmt.Errorf("discard public failure identity changed")
	}
	switch source.Action {
	case "restore":
		frozen, err := originalRequest.ResourceFor("restore")
		if err != nil {
			return currentMachine, err
		}
		if source.Input.Restore == nil || frozen.TenantID != tenantID || frozen.SandboxID != source.Input.SandboxID || frozen.SnapshotID != source.Input.Restore.Snapshot.ID || frozen.ExpectedInstance != source.ExpectedInstance {
			return currentMachine, fmt.Errorf("discard original restore request changed")
		}
	case "clone":
		frozen, err := originalRequest.ResourceFor("clone")
		if err != nil {
			return currentMachine, err
		}
		if source.Input.Restore == nil || frozen.TenantID != tenantID || frozen.SnapshotID != source.Input.Restore.Snapshot.ID {
			return currentMachine, fmt.Errorf("discard original clone request changed")
		}
	default:
		frozen, err := originalRequest.ResourceFor("claim")
		if err != nil {
			return currentMachine, err
		}
		if frozen.TenantID != tenantID || frozen.Image != source.Input.Resource.Config.Image || frozen.Shape != source.Input.Resource.Config.Shape {
			return currentMachine, fmt.Errorf("discard original cold request changed")
		}
	}
	if request.ExpectedInstance != source.Input.Resource.Instance {
		return currentMachine, fmt.Errorf("discard instance differs from candidate")
	}
	if err = machine.VerifyInstance(ctx, tx, source.OperationID, source.Input.Resource, nil); err != nil {
		return currentMachine, err
	}
	if err = machine.VerifyVersion(ctx, tx, source); err != nil {
		return currentMachine, err
	}
	if source.Input.Restore != nil {
		if err = vr.proofs.Snapshots().RestoreRelations(ctx, tx, source); err != nil {
			return currentMachine, err
		}
	}
	return currentMachine, nil
}

func (vr *VMReclamation) discardProof(ctx context.Context, tx *sql.Tx, step DiscardStep) (machine.VMRecord, error) {
	currentMachine, err := vr.discardSource(ctx, tx, step.Input)
	if err != nil {
		return currentMachine, err
	}
	input, source := step.Input, step.Input.Source
	current, err := machine.LoadOwnership(ctx, tx, source.Candidate)
	if err != nil {
		return currentMachine, err
	}
	currentMachine = current.Record
	if !current.Owned || current.Instance != input.CurrentInstance || current.Owner != step.OperationID || !currentMachine.Deleting || !reflect.DeepEqual(currentMachine.Resource, source.Input.Resource) || currentMachine.AgentReady || currentMachine.Verified && current.State != "stopped" {
		return currentMachine, fmt.Errorf("discard lost current VM ownership")
	}
	record, err := LoadSandbox(ctx, tx, input.Request.SandboxID, input.Request.TenantID)
	if err != nil {
		return currentMachine, err
	}
	if record.State != "terminated" || record.OperationID != step.OperationID || record.SourceOperation != source.OperationID || record.VMID != source.Candidate || record.Instance != "" {
		return currentMachine, fmt.Errorf("discard sandbox destination changed")
	}
	operations := workflow.NewRepositoryInTx(tx)
	projection, err := operations.LoadProjectionSource(ctx, step.OperationID)
	if err != nil {
		return currentMachine, err
	}
	result := projection.Result
	if workflow.IsTerminal(projection.Status) || projection.ScopeKind != "tenant" || projection.ScopeID != input.Request.TenantID || !projection.Request.Equal(input.Request.operationRequest()) || result.SandboxID != record.ID || result.VMID != source.Candidate {
		return currentMachine, fmt.Errorf("discard operation identity changed")
	}
	var witnessHash string
	for _, cleanup := range []struct {
		id        string
		operation string
		status    string
		input     any
	}{
		{"blocked:" + source.OperationID, source.OperationID, "transferred", source.Input},
		{"discard:" + step.OperationID, step.OperationID, "pending", input},
	} {
		if witnessHash, err = machine.CleanupBody(ctx, tx, machine.CleanupQuery{
			ID:           cleanup.id,
			OperationID:  cleanup.operation,
			ResourceKind: "vm",
			ResourceID:   source.Candidate,
			Status:       cleanup.status,
		}); err != nil {
			return currentMachine, err
		}
		if witnessHash != workflow.Digest(workflow.Encode(cleanup.input)) {
			return currentMachine, fmt.Errorf("discard cleanup responsibility changed")
		}
	}
	shape := source.Input.Resource.Config.Shape
	vmBytes := source.Input.RuntimeBytes
	generations, err := vr.proofs.CleanupGenerations(ctx, tx, source, machine.CostHolder{
		Kind: "cleanup",
		ID:   step.OperationID + ":discard",
	})
	if err != nil {
		return currentMachine, err
	}
	if err = machine.CheckGenerationCounts(ctx, tx, source, generations); err != nil {
		return currentMachine, err
	}
	expectedBacking := 0
	for _, generation := range generations {
		if generation.State.BackingReady {
			expectedBacking++
		}
	}
	if count, err := machine.CountVMHostCharge(ctx, tx, source.Candidate, store.HostBound{
		Bytes:     vmBytes,
		MemoryMiB: shape.MemoryMiB + 128,
		CPUs:      int64(shape.VCPUs),
	}); err != nil || count != 1 {
		return currentMachine, fmt.Errorf("discard responsibility proof incomplete: %v", err)
	}
	type countCheck struct {
		read func() (int64, error)
		want int64
	}
	checks := []countCheck{
		{func() (int64, error) {
			return CountVMOwnerHolders(ctx, tx, source.Candidate)
		}, 1},
		{func() (int64, error) {
			return machine.CountStepImageHolder(ctx, tx, step.OperationID, source.Input.Resource.Config.Image)
		}, 1},
		{func() (int64, error) {
			return machine.CountUnfinishedCleanupResource(ctx, tx, "vm", source.Candidate)
		}, 2},
	}
	for _, cost := range []tenant.Cost{
		{
			CostIdentity: tenant.CostIdentity{
				TenantID:        input.Request.TenantID,
				Kind:            "pending_storage",
				Key:             source.OperationID + ":resource",
				SourceOperation: source.OperationID,
			},
			StorageMiB: shape.DiskMiB,
		},
		{
			CostIdentity: tenant.CostIdentity{
				TenantID:        input.Request.TenantID,
				Kind:            source.Input.SlotBudget.Kind,
				Key:             record.ID,
				SourceOperation: source.Input.SlotOperation,
			},
			Slots: source.Input.SlotBudget.Units,
		},
	} {
		checks = append(checks,
			countCheck{func() (int64, error) {
				return tenant.CountMatchingCost(ctx, tx, cost)
			}, 1},
			countCheck{func() (int64, error) {
				return countCostHolders(ctx, tx, cost.CostIdentity)
			}, 1},
			countCheck{func() (int64, error) {
				return CountCostHolder(ctx, tx, cost.CostIdentity, machine.CostHolder{
					Kind: "cleanup",
					ID:   step.OperationID + ":discard",
				})
			}, 1},
		)
	}
	if count, err := machine.CountVMBackings(ctx, tx, source.Candidate); err != nil || count != int64(expectedBacking) {
		return currentMachine, fmt.Errorf("discard responsibility proof (vm backings): got %d want %d (err=%v)", count, expectedBacking, err)
	}
	if count, err := machine.RetainedGenerationCount(ctx, tx, source.Candidate); err != nil || count != int64(len(generations)) {
		return currentMachine, fmt.Errorf("discard responsibility proof (vm generations): got %d want %d (err=%v)", count, len(generations), err)
	}
	for _, check := range checks {
		if count, err := check.read(); err != nil || count != check.want {
			return currentMachine, fmt.Errorf("discard responsibility proof incomplete: %v", err)
		}
	}
	warm, err := vr.warmCustody.VMUsers(ctx, tx, source.Candidate)
	if err != nil || warm != 0 {
		return currentMachine, fmt.Errorf("discard responsibility proof incomplete: %v", err)
	}
	return currentMachine, nil
}
