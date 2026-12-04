package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

type DiscardRequest struct {
	TenantID          string `json:"tenant_id"`
	Key               string `json:"key"`
	SandboxID         string `json:"sandbox_id"`
	FailedOperationID string `json:"failed_operation_id"`
	ExpectedInstance  string `json:"expected_instance"`
}

// DiscardInput freezes a failed intent, not a synthesized success witness.
// CurrentInstance can remain empty for a candidate that never reached launch.
type DiscardInput struct {
	Request         DiscardRequest `json:"request"`
	Source          ResourceStep   `json:"source"`
	CurrentInstance string         `json:"current_instance"`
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

func (vr *VMReclamation) AdmitDiscardForParent(ctx context.Context, request DiscardRequest, parent ResourceParent) (workflow.State, error) {
	var empty workflow.State
	if request.TenantID == "" || request.SandboxID == "" || request.Key == "" || len(request.Key) > 256 || !loom.ValidResourceID(request.FailedOperationID, "op-") || !loom.ValidResourceID(request.ExpectedInstance, "run-") {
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
		operations := workflow.NewInTx(tx)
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
		record, err := vr.collaborator.ReadSandbox(ctx, tx, request.SandboxID, request.TenantID)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: sandbox not found", errs.ErrNotFound)
		}
		if err != nil {
			return err
		}
		if err = AllocationCleanupFence(ctx, tx, record.VMID, parent); err != nil {
			return err
		}
		if record.State == "terminated" {
			return fmt.Errorf("%w: reuse the admitted discard key", errs.ErrConflict)
		}
		if record.SourceOperation != request.FailedOperationID || record.OperationID != request.FailedOperationID || record.Instance != "" {
			return fmt.Errorf("%w: discard source differs from original undelivered sandbox", errs.ErrConflict)
		}
		source, err := LoadResourceStepInTx(ctx, tx, request.FailedOperationID)
		if err != nil {
			return err
		}
		currentMachine, current, owner, err := LoadVMInTx(ctx, tx, source)
		if err != nil {
			return err
		}
		if owner != source.OperationID || currentMachine.Deleting || currentMachine.Verified || currentMachine.AgentReady || source.Candidate != record.VMID || current != "" && !ExpectedCurrentInstance(source, current) {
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
		if err = AdmitResourceParent(ctx, tx, parent, ResourceAdmission{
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
		if err = store.RequireOne(dbgen.New(tx).InsertCleanupIntent(ctx, dbgen.InsertCleanupIntentParams{
			ID:           "discard:" + state.ID,
			OperationID:  state.ID,
			ResourceKind: "vm",
			ResourceID:   source.Candidate,
			StepKey:      "discard",
			WitnessHash:  workflow.Digest(payload),
		})); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).TransferBlockedCleanupResource(ctx, dbgen.TransferBlockedCleanupResourceParams{
			ID:           "blocked:" + source.OperationID,
			OperationID:  source.OperationID,
			ResourceKind: "vm",
			ResourceID:   source.Candidate,
		})); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).TransferOwnership(ctx, dbgen.TransferOwnershipParams{
			ID:       source.Candidate,
			Instance: current,
			PreviousOwner: sql.NullString{
				String: source.OperationID,
				Valid:  true,
			},
			NextOwner: sql.NullString{
				String: state.ID,
				Valid:  true,
			},
		})); err != nil {
			return err
		}
		if err = vr.collaborator.TerminateSandbox(ctx, tx, SandboxTermination{
			Sandbox:     record,
			OperationID: state.ID,
			TenantID:    request.TenantID,
		}); err != nil {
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

func (vr *VMReclamation) discardSource(ctx context.Context, tx *sql.Tx, input DiscardInput) (VMRecord, error) {
	var currentMachine VMRecord
	source, request := input.Source, input.Request
	if err := vr.validateStep(source); err != nil {
		return currentMachine, err
	}
	if (source.Action != "cold_start" && source.Action != "clone" && source.Action != "restore") || source.Status != "failed" || source.State.Witness != "" || (source.Input.Restore != nil && !source.State.RestoreBlocked) || source.OperationID != request.FailedOperationID || source.Input.SandboxID != request.SandboxID || source.Input.TenantID != request.TenantID || source.Input.Resource.Instance != request.ExpectedInstance || (input.CurrentInstance != "" && !ExpectedCurrentInstance(source, input.CurrentInstance)) {
		return currentMachine, fmt.Errorf("discard requires frozen failed generation intent")
	}
	historical, err := LoadResourceStepInTx(ctx, tx, source.OperationID)
	if err != nil {
		return currentMachine, err
	}
	if !reflect.DeepEqual(historical, source) {
		return currentMachine, fmt.Errorf("discard failed history changed")
	}
	if source.Input.FailureSlotDestination != nil {
		parent, err := vr.collaborator.VerifyResumeDestination(vr.ctx, tx, source.Input.FailureSlotDestination)
		if err != nil {
			return currentMachine, err
		}
		childOp, _, err := LoadChildOperationInTx(ctx, tx, parent.OperationID, "clone")
		if err != nil {
			return currentMachine, err
		}
		if childOp.ID != source.OperationID || parent.TenantID != source.Input.TenantID || parent.SandboxID != source.Input.SandboxID {
			return currentMachine, fmt.Errorf("discard resume slot source changed")
		}
	}
	projection, err := workflow.NewInTx(tx).LoadProjectionSource(ctx, source.OperationID)
	if err != nil {
		return currentMachine, err
	}
	status, kind, tenant := projection.Status, projection.ScopeKind, projection.ScopeID
	result, originalRequest := projection.Result, projection.Request
	if status != "failed" || kind != "tenant" || tenant != request.TenantID || result.VMID != source.Candidate || result.SandboxID != request.SandboxID || result.ResourceReady {
		return currentMachine, fmt.Errorf("discard public failure identity changed")
	}
	switch source.Action {
	case "restore":
		frozen, err := originalRequest.ResourceFor("restore")
		if err != nil {
			return currentMachine, err
		}
		if source.Input.Restore == nil || frozen.TenantID != tenant || frozen.SandboxID != source.Input.SandboxID || frozen.SnapshotID != source.Input.Restore.Snapshot.ID || frozen.ExpectedInstance != source.ExpectedInstance {
			return currentMachine, fmt.Errorf("discard original restore request changed")
		}
	case "clone":
		frozen, err := originalRequest.ResourceFor("clone")
		if err != nil {
			return currentMachine, err
		}
		if source.Input.Restore == nil || frozen.TenantID != tenant || frozen.SnapshotID != source.Input.Restore.Snapshot.ID {
			return currentMachine, fmt.Errorf("discard original clone request changed")
		}
	default:
		frozen, err := originalRequest.ResourceFor("claim")
		if err != nil {
			return currentMachine, err
		}
		if frozen.TenantID != tenant || frozen.Image != source.Input.Resource.Config.Image || frozen.Shape != source.Input.Resource.Config.Shape {
			return currentMachine, fmt.Errorf("discard original cold request changed")
		}
	}
	if request.ExpectedInstance != source.Input.Resource.Instance {
		return currentMachine, fmt.Errorf("discard instance differs from candidate")
	}
	if err = VerifyInstance(ctx, tx, source.OperationID, source.Input.Resource, nil); err != nil {
		return currentMachine, err
	}
	if err = VerifyVersion(ctx, tx, source); err != nil {
		return currentMachine, err
	}
	if source.Input.Restore != nil {
		if err = vr.proofs.Snapshots().RestoreRelations(ctx, tx, source); err != nil {
			return currentMachine, err
		}
	}
	return currentMachine, nil
}

func (vr *VMReclamation) discardProof(ctx context.Context, tx *sql.Tx, step DiscardStep) (VMRecord, error) {
	currentMachine, err := vr.discardSource(ctx, tx, step.Input)
	if err != nil {
		return currentMachine, err
	}
	input, source := step.Input, step.Input.Source
	current, err := LoadOwnershipInTx(ctx, tx, source.Candidate)
	if err != nil {
		return currentMachine, err
	}
	currentMachine = current.Record
	if !current.Owned || current.Instance != input.CurrentInstance || current.Owner != step.OperationID || !currentMachine.Deleting || !reflect.DeepEqual(currentMachine.Resource, source.Input.Resource) || currentMachine.AgentReady || currentMachine.Verified && current.State != "stopped" {
		return currentMachine, fmt.Errorf("discard lost current VM ownership")
	}
	record, err := vr.collaborator.ReadSandbox(ctx, tx, input.Request.SandboxID, input.Request.TenantID)
	if err != nil {
		return currentMachine, err
	}
	if record.State != "terminated" || record.OperationID != step.OperationID || record.SourceOperation != source.OperationID || record.VMID != source.Candidate || record.Instance != "" {
		return currentMachine, fmt.Errorf("discard sandbox destination changed")
	}
	operations := workflow.NewInTx(tx)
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
		if witnessHash, err = dbgen.New(tx).CleanupBody(ctx, dbgen.CleanupBodyParams{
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
	generations, err := vr.proofs.CleanupGenerations(ctx, tx, source, CostHolder{
		Kind: "cleanup",
		ID:   step.OperationID + ":discard",
	})
	if err != nil {
		return currentMachine, err
	}
	if err = checkGenerationCounts(ctx, tx, source, generations); err != nil {
		return currentMachine, err
	}
	expectedBacking := 0
	for _, generation := range generations {
		if generation.State.BackingReady {
			expectedBacking++
		}
	}
	if count, err := CountVMHostCharge(ctx, tx, source.Candidate, quota.HostBound{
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
			return CountStepImageHolder(ctx, tx, step.OperationID, source.Input.Resource.Config.Image)
		}, 1},
		{func() (int64, error) {
			return dbgen.New(tx).CountUnfinishedCleanupResource(ctx, dbgen.CountUnfinishedCleanupResourceParams{
				ResourceKind: "vm",
				ResourceID:   source.Candidate,
			})
		}, 2},
	}
	for _, cost := range []quota.Cost{
		{
			CostIdentity: quota.CostIdentity{
				TenantID:        input.Request.TenantID,
				Kind:            "pending_storage",
				Key:             source.OperationID + ":resource",
				SourceOperation: source.OperationID,
			},
			StorageMiB: shape.DiskMiB,
		},
		{
			CostIdentity: quota.CostIdentity{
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
				return quota.CountMatchingCost(ctx, tx, cost)
			}, 1},
			countCheck{func() (int64, error) {
				return CountCostHolders(ctx, tx, cost.CostIdentity)
			}, 1},
			countCheck{func() (int64, error) {
				return CountCostHolder(ctx, tx, cost.CostIdentity, CostHolder{
					Kind: "cleanup",
					ID:   step.OperationID + ":discard",
				})
			}, 1},
		)
	}
	if count, err := dbgen.New(tx).CountVMBackings(ctx, source.Candidate); err != nil || count != int64(expectedBacking) {
		return currentMachine, fmt.Errorf("discard responsibility proof (vm backings): got %d want %d (err=%v)", count, expectedBacking, err)
	}
	if count, err := RetainedGenerationCount(ctx, tx, source.Candidate); err != nil || count != int64(len(generations)) {
		return currentMachine, fmt.Errorf("discard responsibility proof (vm generations): got %d want %d (err=%v)", count, len(generations), err)
	}
	for _, check := range checks {
		if count, err := check.read(); err != nil || count != check.want {
			return currentMachine, fmt.Errorf("discard responsibility proof incomplete: %v", err)
		}
	}
	warm, err := vr.usage.VMUsers(ctx, tx, source.Candidate)
	if err != nil || warm != 0 {
		return currentMachine, fmt.Errorf("discard responsibility proof incomplete: %v", err)
	}
	return currentMachine, nil
}
