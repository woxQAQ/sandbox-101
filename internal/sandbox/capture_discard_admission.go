package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// AdmitCaptureDiscard keeps the source VM and its disk. The caller explicitly
// supplies a completed stop operation; cleanup never infers that writers exited.
func (cd *CaptureDiscard) AdmitCaptureDiscard(ctx context.Context, request CaptureDiscardRequest) (workflow.State, error) {
	return cd.AdmitForParent(ctx, request, nil)
}

func (cd *CaptureDiscard) AdmitForParent(ctx context.Context, request CaptureDiscardRequest, parent machine.ResourceParent) (workflow.State, error) {
	var empty workflow.State
	if request.TenantID == "" || request.SandboxID == "" || request.Key == "" || len(request.Key) > 256 || !storage.ValidResourceID(request.FailedOperationID, "op-") || !storage.ValidResourceID(request.ExpectedInstance, "run-") || !storage.ValidResourceID(request.StopOperationID, "op-") {
		return empty, fmt.Errorf("%w: capture discard requires tenant, sandbox, failed capture, stopped instance and key", errs.ErrInvalid)
	}
	frozen := request.operationRequest()
	var accepted, conflictState workflow.State
	replayed := false
	err := store.WithWriteTxIf(ctx, cd.store.Database, func() error {
		if cd.store.ManualRecovery {
			return fmt.Errorf("%w: manual recovery mode does not authorize new effects", errs.ErrManualRecovery)
		}
		if cd.lifetime.Closing() {
			return fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
		}
		return nil
	}, func(tx *sql.Tx) error {
		if existing, found, err := workflow.NewRepositoryInTx(tx).FindByIdempotencyKey(ctx, workflow.Scope{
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
		source, err := machine.LoadCapture(ctx, tx, request.FailedOperationID)
		if err != nil {
			return err
		}
		if err = machine.AllocationCleanupFence(ctx, tx, source.Input.Source.Candidate, parent); err != nil {
			return err
		}
		stop, err := LoadStop(ctx, tx, request.StopOperationID)
		if err != nil {
			return err
		}
		state := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SandboxID:  request.SandboxID,
				VMID:       source.Input.Source.Candidate,
				SnapshotID: source.Input.Snapshot.ID,
			},
		}
		input := CaptureDiscardInput{
			Request:  request,
			Source:   source,
			StopHash: stop.Hash,
		}
		if authority, ok := parent.(lifecycleParentAuthority); ok {
			input.Lifecycle = authority.LifecycleOperation()
		}
		if err = machine.AdmitResourceParent(ctx, tx, parent, machine.ResourceAdmission{
			Child:     state,
			Kind:      "capture_discard",
			Candidate: source.Input.Snapshot.ID,
			Request:   frozen,
		}); err != nil {
			return err
		}
		payload := workflow.Encode(input)
		step := CaptureDiscardStep{
			OperationID: state.ID,
			Hash:        workflow.Digest(payload),
			Input:       input,
			Phase:       "admitted",
			Status:      "pending",
		}
		if err = cd.captureDiscardAdmissionProof(ctx, tx, step); err != nil {
			return err
		}
		operations := workflow.NewRepositoryInTx(tx)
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
			StepKey:             "capture_discard",
			Action:              "capture_discard",
			Input:               payload,
			CandidateResourceID: source.Input.Snapshot.ID,
			ExpectedInstance:    request.ExpectedInstance,
			Status:              "pending",
			Phase:               step.Phase,
		}); err != nil {
			return err
		}
		if err = machine.MarkFailedSnapshotDeleting(ctx, tx, source.Input.Snapshot.ID); err != nil {
			return err
		}
		if err = machine.ClaimStopped(ctx, tx, source.Input.Source.Candidate, request.ExpectedInstance, state.ID); err != nil {
			return err
		}
		// The capture cleanup transfer below and this step's own cleanup registration
		// are the handoff: the failed capture's staging budget is held by this step
		// from here on.
		if err = machine.TransferBlockedCleanup(ctx, tx, "capture:"+source.OperationID, source.OperationID); err != nil {
			return err
		}
		if err = machine.InsertCleanupIntent(ctx, tx, machine.CleanupIntent{
			ID:           "capture_discard:" + state.ID,
			ResourceKind: "snapshot",
			ResourceID:   source.Input.Snapshot.ID,
			WitnessHash:  workflow.Digest(payload),
			OperationID:  state.ID,
			StepKey:      "capture_discard",
		}); err != nil {
			return err
		}
		if err = cd.captureDiscardProof(ctx, tx, step); err != nil {
			return err
		}
		if err = cd.fault("capture_discard_admission_before_commit"); err != nil {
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
			cd.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	if err = cd.fault("capture_discard_admitted"); err != nil {
		return accepted, err
	}
	cd.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}

// verifyCaptureDiscardSource verifies the immutable failure and stopped source
// against the owner expected at this transaction boundary. Custody transfer and
// the admitted child operation are checked by their separate stage entrypoints.
func (cd *CaptureDiscard) verifyCaptureDiscardSource(ctx context.Context, tx *sql.Tx, step CaptureDiscardStep, expectedOwner string) (SandboxRecord, error) {
	var empty SandboxRecord
	input, request := step.Input, step.Input.Request
	source := input.Source
	resource := source.Input.Source
	historical, err := machine.LoadCapture(ctx, tx, request.FailedOperationID)
	if err != nil {
		return empty, err
	}
	if !reflect.DeepEqual(historical, source) || source.OperationID != request.FailedOperationID || source.Status != "failed" || source.State.ResumeRequired || source.State.Error == "" || source.Input.Request.TenantID != request.TenantID || source.Input.Request.SandboxID != request.SandboxID || source.Input.Request.ExpectedInstance != request.ExpectedInstance || resource.State.Witness != request.ExpectedInstance {
		return empty, fmt.Errorf("capture discard requires immutable resumed failure")
	}
	if err = cd.proofs.VerifyGeneration(ctx, tx, resource); err != nil {
		return empty, err
	}
	generations, err := cd.proofs.GenerationHistory(ctx, tx, resource)
	if err != nil {
		return empty, err
	}
	if err = machine.CheckGenerationCounts(ctx, tx, resource, append(generations, resource)); err != nil {
		return empty, err
	}
	stopped, err := LoadStop(ctx, tx, request.StopOperationID)
	if err != nil {
		return empty, err
	}
	if stopped.Hash != input.StopHash || stopped.Status != "succeeded" || stopped.Phase != "complete" || stopped.Input.SourceOperation != resource.OperationID || stopped.Input.SourceHash != resource.Hash || stopped.Input.Request.TenantID != request.TenantID || stopped.Input.Request.SandboxID != request.SandboxID || stopped.Input.Request.ExpectedInstance != request.ExpectedInstance {
		return empty, fmt.Errorf("capture discard stop proof changed")
	}
	sandboxRecord, err := LoadSandbox(ctx, tx, request.SandboxID, request.TenantID)
	if err != nil {
		return empty, err
	}
	allowedState := sandboxRecord.State == "provisioning"
	if input.Lifecycle != "" {
		parent, err := LoadLifecycleStep(ctx, tx, input.Lifecycle)
		if err != nil {
			return empty, err
		}
		fence, err := LifecycleFence(ctx, tx, sandboxRecord.ID)
		if err != nil {
			return empty, err
		}
		found := false
		for _, ref := range parent.Input.CaptureFailures {
			if ref.OperationID == source.OperationID && ref.InputHash == source.Hash {
				found = true
			}
		}
		stopOp, _, err := machine.LoadChildOperationInTx(ctx, tx, parent.OperationID, "stop")
		if err != nil {
			return empty, err
		}
		if !found || workflow.IsTerminal(parent.Status) || parent.Input.Command.Action != "release" || parent.Input.OwnerTenantID != request.TenantID || parent.Input.Sandbox.ID != request.SandboxID || parent.Input.Source.OperationID != resource.OperationID || parent.Input.SourceInstance != request.ExpectedInstance || stopOp.ID != request.StopOperationID || fence != parent.OperationID {
			return empty, fmt.Errorf("capture discard release authority changed")
		}
		allowedState = sandboxRecord.State == parent.Input.Sandbox.State
	}
	var frozenSandbox SandboxRecord
	if err := json.Unmarshal(source.Input.Owner, &frozenSandbox); err != nil {
		return empty, fmt.Errorf("capture discard frozen owner invalid: %w", err)
	}
	if !reflect.DeepEqual(sandboxRecord, frozenSandbox) || sandboxRecord.SourceOperation != resource.OperationID || sandboxRecord.Instance != request.ExpectedInstance || !allowedState {
		return empty, fmt.Errorf("capture discard current sandbox ownership changed")
	}
	currentOwnership, err := machine.LoadVM(ctx, tx, resource)
	if err != nil {
		return empty, err
	}
	currentMachine, current, owner := currentOwnership.Record, currentOwnership.Instance, currentOwnership.Owner
	if owner != expectedOwner || current != request.ExpectedInstance || currentOwnership.State != "stopped" || currentMachine.Deleting || !currentMachine.Verified || currentMachine.AgentReady || !reflect.DeepEqual(currentMachine.Resource, resource.Input.Resource) {
		return empty, fmt.Errorf("capture discard current stopped instance changed")
	}
	projection, err := workflow.NewRepositoryInTx(tx).LoadProjectionSource(ctx, source.OperationID)
	if err != nil {
		return empty, err
	}
	result := projection.Result
	if !projection.Request.Equal(source.Input.Request.OperationRequest()) || projection.Status != "failed" || projection.ScopeKind != "tenant" || projection.ScopeID != request.TenantID || result.Error != source.State.Error || result.SnapshotID != source.Input.Snapshot.ID || result.VMID != resource.Candidate || result.SandboxID != sandboxRecord.ID {
		return empty, fmt.Errorf("capture discard original terminal result changed")
	}
	snapshot := source.Input.Snapshot
	if snapshot.OperationID != source.OperationID || snapshot.TenantID != request.TenantID || snapshot.SourceVM != resource.Candidate || snapshot.SourceInstance != request.ExpectedInstance || snapshot.Manifest != nil || snapshot.Dir != filepath.Join(cd.store.Directory, "snapshots", snapshot.ID) {
		return empty, fmt.Errorf("capture discard destination changed")
	}
	return sandboxRecord, nil
}
