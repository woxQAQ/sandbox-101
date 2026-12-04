package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

func (cc *CaptureCleanup) Admit(ctx context.Context, request CaptureCleanupRequest, parent ResourceParent) (workflow.State, error) {
	var empty workflow.State
	if request.TenantID == "" || request.Key == "" || len(request.Key) > 256 || !loom.ValidResourceID(request.CaptureOperationID, "op-") || !loom.ValidResourceID(request.StopOperationID, "op-") {
		return empty, fmt.Errorf("%w: raw capture cleanup requires original capture and stop proof", errs.ErrInvalid)
	}
	frozen := request.operationRequest()
	var accepted, conflictState workflow.State
	replayed := false
	err := store.WithWriteTxIf(ctx, cc.store.Database, cc.admissionGate.Check, func(tx *sql.Tx) error {
		if existing, found, err := workflow.NewInTx(tx).FindByIdempotencyKey(ctx, workflow.Scope{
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
		capture, err := LoadCaptureInTx(ctx, tx, request.CaptureOperationID)
		if err != nil {
			return err
		}
		if err = AllocationCleanupFence(ctx, tx, capture.sourceVMID(), parent); err != nil {
			return err
		}
		if authority, ok := parent.(CaptureCleanupParentAuthority); ok {
			if err = authority.VerifyCaptureCleanup(ctx, tx, capture, request.StopOperationID); err != nil {
				return err
			}
		}
		stopped, err := LoadStop(ctx, tx, request.StopOperationID)
		if err != nil {
			return err
		}
		if capture.Input.Request.TenantID != request.TenantID || stopped.Status != "succeeded" || stopped.Phase != "complete" || stopped.Input.SourceOperation != capture.Input.Source.OperationID || stopped.Input.SourceHash != capture.Input.Source.Hash || stopped.Input.Request.ExpectedInstance != capture.Input.Request.ExpectedInstance || stopped.Input.Request.TenantID != request.TenantID || stopped.Input.Request.SandboxID != capture.Input.Request.SandboxID {
			return fmt.Errorf("%w: raw capture stop proof differs from captured generation", errs.ErrConflict)
		}
		if err = CaptureCleanupProof(ctx, tx, capture, CaptureCleanupTarget{
			VMID:     capture.sourceVMID(),
			Instance: capture.Input.Request.ExpectedInstance,
			Status:   "pending",
		}); err != nil {
			return err
		}
		source, err := LoadResourceStepInTx(ctx, tx, capture.Input.Source.OperationID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(source, capture.Input.Source) {
			return fmt.Errorf("%w: raw capture source history changed", errs.ErrConflict)
		}
		currentMachine, instance, owner, err := LoadVMInTx(ctx, tx, source)
		if err != nil {
			return err
		}
		if owner != "" || instance != source.State.Witness || currentMachine.Deleting || currentMachine.AgentReady || !currentMachine.Verified {
			return fmt.Errorf("%w: raw capture source is not stopped and unowned", errs.ErrConflict)
		}
		sandbox, err := cc.collaborator.ReadSandbox(ctx, tx, capture.Input.Request.SandboxID, request.TenantID)
		if err != nil {
			return err
		}
		if sandbox.SourceOperation != source.OperationID || sandbox.Instance != source.State.Witness || sandbox.VMID != source.Candidate {
			return fmt.Errorf("%w: raw capture source ownership changed", errs.ErrConflict)
		}
		operations := workflow.NewInTx(tx)
		state := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SandboxID:  sandbox.ID,
				VMID:       source.Candidate,
				SnapshotID: capture.Input.Snapshot.ID,
			},
		}
		input := captureCleanupInput{
			Request: request,
			Capture: capture,
			Stop:    stopped,
		}
		payload := workflow.Encode(input)
		if err = AdmitResourceParent(ctx, tx, parent, ResourceAdmission{
			Child:     state,
			Kind:      "capture_cleanup",
			Candidate: source.Candidate,
			Request:   frozen,
		}); err != nil {
			return err
		}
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
			StepKey:             "capture_cleanup",
			Action:              "capture_cleanup",
			Input:               payload,
			CandidateResourceID: source.Candidate,
			ExpectedInstance:    source.State.Witness,
			Status:              "pending",
			Phase:               "admitted",
		}); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).TransferPendingCleanupResource(ctx, dbgen.TransferPendingCleanupResourceParams{
			ID:           "capture:" + capture.OperationID,
			OperationID:  capture.OperationID,
			ResourceKind: "capture",
			ResourceID:   source.Candidate,
		})); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).InsertCleanupIntent(ctx, dbgen.InsertCleanupIntentParams{
			ID:           "raw:" + state.ID,
			OperationID:  state.ID,
			ResourceKind: "capture_raw",
			ResourceID:   source.Candidate,
			StepKey:      "capture_cleanup",
			WitnessHash:  workflow.Digest(payload),
		})); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).ClaimStopped(ctx, dbgen.ClaimStoppedParams{
			ID:       source.Candidate,
			Instance: source.State.Witness,
			Owner: sql.NullString{
				String: state.ID,
				Valid:  true,
			},
		})); err != nil {
			return err
		}
		if err = cc.fault("capture_cleanup_admission_before_commit"); err != nil {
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
			cc.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	cc.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}

// CaptureCleanupParentAuthority verifies a frozen rollback's raw capture and
// original stop child before resource cleanup admission. It performs no effects.
type CaptureCleanupParentAuthority interface {
	// VerifyCaptureCleanup checks the parent's authority over this capture and stop in the caller's transaction.
	VerifyCaptureCleanup(ctx context.Context, tx *sql.Tx, capture CaptureStep, stopOperationID string) error
}

// AllocationCleanupFence keeps a detached pool member unavailable to every new
// resource workflow while its independent collector retains responsibility.
func AllocationCleanupFence(ctx context.Context, database store.DBTX, vm string, parent ResourceParent) error {
	pending, err := dbgen.New(database).CountPendingCleanupResource(ctx, dbgen.CountPendingCleanupResourceParams{
		ResourceKind: "direct_policy",
		ResourceID:   vm,
	})
	if err != nil {
		return err
	}
	if pending != 0 {
		return fmt.Errorf("%w: allocation has unresolved direct policy retirement", errs.ErrConflict)
	}
	owner, err := dbgen.New(database).PendingCleanupResourceOwner(ctx, dbgen.PendingCleanupResourceOwnerParams{
		ResourceKind: "supply_cleanup",
		ResourceID:   vm,
	})

	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	collector, ok := parent.(SupplyCleanupAuthority)
	if !ok {
		return fmt.Errorf("%w: allocation is fenced by independent supply cleanup", errs.ErrConflict)
	}
	collectorID, valid := collector.SupplyCleanupOperation()
	if !valid || collectorID != owner {
		return fmt.Errorf("%w: allocation is fenced by independent supply cleanup", errs.ErrConflict)
	}
	return nil
}

// CaptureCleanupTarget identifies the exact source instance and the retained
// cleanup state expected at this transaction boundary.
type CaptureCleanupTarget struct {
	VMID     string
	Instance string
	Status   string
}

// CaptureCleanupProof checks historical publication separately from the current
// cleanup destination. Publication never by itself retires raw VMM output.
func CaptureCleanupProof(ctx context.Context, tx *sql.Tx, step CaptureStep, target CaptureCleanupTarget) error {
	vm, instance, status := target.VMID, target.Instance, target.Status
	current, err := LoadCaptureInTx(ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, step) || step.Status != "succeeded" || step.State.Phase != "complete" || step.State.ResumeRequired || !step.State.Materialized || !step.State.ArtifactsSynced || !loom.CompleteCaptureFiles(step.State.Files) || step.State.Boundary == nil || step.Input.Source.Candidate != vm || step.Input.Request.ExpectedInstance != instance {
		return fmt.Errorf("raw capture lacks frozen publication proof")
	}
	r := step.Input.Source.Input.Resource
	if step.State.Boundary.Path != filepath.Join(r.Dir, "capture", step.OperationID) {
		return fmt.Errorf("raw capture boundary differs from historical source")
	}
	body, err := dbgen.New(tx).CleanupBody(ctx, dbgen.CleanupBodyParams{
		ID:           "capture:" + step.OperationID,
		OperationID:  step.OperationID,
		ResourceKind: "capture",
		ResourceID:   vm,
		Status:       status,
	})
	if err != nil {
		return err
	}
	if body != step.Hash {
		return fmt.Errorf("raw capture cleanup input changed")
	}
	count, err := CountStepImageHolder(ctx, tx, step.OperationID, r.Config.Image)
	if err != nil || count != 1 {
		return fmt.Errorf("raw capture image dependency missing: %v", err)
	}
	if count, err = countVMSourceCaptureStep(ctx, tx, vm, step.OperationID); err != nil || count != 1 {
		return fmt.Errorf("raw capture source VM holder missing: %v", err)
	}
	return nil
}

// loadPendingReleaseCaptures loads and verifies the captures still pending
// cleanup for a released VM; it performs no deletion.
