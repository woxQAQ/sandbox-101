package sandbox

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/loom/storage"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

// AdmitCapture fixes the source instance, destination, authorization and peak
// responsibility before any pause. Sandbox checkpoint/pause publication is separate.
func (c *Captures) AdmitCapture(ctx context.Context, request machine.CaptureRequest) (workflow.State, error) {
	return c.AdmitForParent(ctx, request, nil)
}

func (c *Captures) AdmitForParent(ctx context.Context, request machine.CaptureRequest, parent machine.ResourceParent) (workflow.State, error) {
	var empty workflow.State
	if request.TenantID == "" || request.SandboxID == "" || request.Key == "" || len(request.Key) > 256 || !storage.ValidResourceID(request.ExpectedInstance, "run-") {
		return empty, fmt.Errorf("%w: capture requires tenant, sandbox, key and expected instance", errs.ErrInvalid)
	}
	frozen := request.OperationRequest()
	if existing, found, err := workflow.NewRepository(c.store.Database).FindByIdempotencyKey(ctx, workflow.Scope{
		Kind: "tenant",
		ID:   request.TenantID,
	}, request.Key, frozen); found || err != nil {
		if found && err == nil && !workflow.IsTerminal(existing.Status) {
			c.dispatcher.Dispatch(existing.ID)
		}
		return existing, err
	}
	free, err := fsutil.FreeBytes(c.store.Directory)
	if err != nil {
		return empty, err
	}
	compatibility, cpu := c.backend.Compatibility(), loomtypes.CPUIdentity()
	var accepted, conflictState workflow.State
	replayed := false
	err = store.WithWriteTxIf(ctx, c.store.Database, func() error {
		if c.lifetime.Closing() || c.store.ManualRecovery {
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
		sandboxRecord, err := LoadSandbox(ctx, tx, request.SandboxID, request.TenantID)
		if err == sql.ErrNoRows {
			return fmt.Errorf("%w: sandbox not found", errs.ErrNotFound)
		}
		if err != nil {
			return err
		}
		if err = machine.AllocationCleanupFence(ctx, tx, sandboxRecord.VMID, parent); err != nil {
			return err
		}
		if sandboxRecord.Instance != request.ExpectedInstance || (sandboxRecord.State != "provisioning" && sandboxRecord.State != "running") {
			return fmt.Errorf("%w: capture source instance or state changed", errs.ErrConflict)
		}
		source, err := machine.LoadResourceStep(ctx, tx, sandboxRecord.SourceOperation)
		if err != nil {
			return err
		}
		if err = c.validateStep(source); err != nil {
			return err
		}
		if (source.Action != "cold_start" && source.Action != "clone") || source.Status != "succeeded" || source.State.Witness != request.ExpectedInstance || source.State.Observation == nil || source.State.DiskIdentity == nil || source.Input.TenantID != request.TenantID || source.Input.SandboxID != sandboxRecord.ID || source.Candidate != sandboxRecord.VMID {
			return fmt.Errorf("%w: capture requires original successful resource witness", errs.ErrManualRecovery)
		}
		currentVM, err := machine.LoadVM(ctx, tx, source)
		if err != nil {
			return err
		}
		currentMachine, instance, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
		if owner != "" || instance != request.ExpectedInstance || currentMachine.Deleting || !currentMachine.Verified || !currentMachine.AgentReady || !reflect.DeepEqual(currentMachine.Resource, source.Input.Resource) {
			return fmt.Errorf("%w: capture source is busy or unverified", errs.ErrConflict)
		}
		limits, err := tenant.LoadLimits(ctx, tx, request.TenantID)
		if err != nil {
			return err
		}
		shape := currentMachine.Resource.Config.Shape
		cost := shape.MemoryMiB + shape.DiskMiB
		usage, err := tenant.CurrentUsage(ctx, tx, request.TenantID)
		if err != nil {
			return err
		}
		if limits.MaxSandboxes < 0 || limits.MaxStorageMiB < 0 || usage.Slots > limits.MaxSandboxes || usage.StorageMiB > limits.MaxStorageMiB || cost > limits.MaxStorageMiB-usage.StorageMiB {
			return fmt.Errorf("%w: capture tenant quota exhausted", errs.ErrExhausted)
		}
		held, err := store.HostUsage(ctx, tx)
		if err != nil {
			return err
		}
		reserve := (2*shape.MemoryMiB + shape.DiskMiB + 224) << 20
		if !held.FitsDisk(free, c.safetyBytes, reserve) {
			return fmt.Errorf("%w: capture host peak reservation exhausted", errs.ErrExhausted)
		}
		state := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SandboxID:  sandboxRecord.ID,
				VMID:       sandboxRecord.VMID,
				SnapshotID: workflow.NewID("snap-"),
			},
		}
		publication := machine.SnapshotRecord{
			ID:             state.Result.SnapshotID,
			TenantID:       request.TenantID,
			OperationID:    state.ID,
			SourceVM:       sandboxRecord.VMID,
			SourceInstance: request.ExpectedInstance,
			Dir:            filepath.Join(c.store.Directory, "snapshots", state.Result.SnapshotID),
		}
		input := machine.CaptureInput{
			Request:      request,
			Source:       source,
			Owner:        workflow.Encode(sandboxRecord),
			Snapshot:     publication,
			Backend:      compatibility,
			Architecture: runtime.GOARCH,
			CPU:          cpu,
		}
		payload := workflow.Encode(input)
		if err = machine.AdmitResourceParent(ctx, tx, parent, machine.ResourceAdmission{
			Child:     state,
			Kind:      "capture",
			Candidate: publication.ID,
			Request:   frozen,
		}); err != nil {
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
			StepKey:             "capture",
			Action:              machine.CaptureAction,
			Input:               payload,
			CandidateResourceID: publication.ID,
			ExpectedInstance:    request.ExpectedInstance,
			Status:              "pending",
			Phase:               "admitted",
			ImageDigest:         source.Input.Resource.Config.Image,
			SourceVMID:          sandboxRecord.VMID,
			Progress: workflow.Encode(machine.CaptureState{
				Phase: "admitted",
			}),
		}); err != nil {
			return err
		}
		if err = machine.AdmitCapturePublication(ctx, tx, publication, reserve); err != nil {
			return err
		}
		if err = tenant.AddCost(ctx, tx, tenant.Cost{
			CostIdentity: tenant.CostIdentity{
				TenantID:        request.TenantID,
				Kind:            "pending_storage",
				Key:             state.ID + ":capture",
				SourceOperation: state.ID,
			},
			StorageMiB: cost,
		}); err != nil {
			return err
		}
		if err = machine.ClaimRunning(ctx, tx, sandboxRecord.VMID, request.ExpectedInstance, state.ID); err != nil {
			return err
		}
		admitted, err := machine.LoadCapture(ctx, tx, state.ID)
		if err != nil {
			return err
		}
		if _, err = c.captureProof(ctx, tx, admitted); err != nil {
			return err
		}
		if err = c.fault("capture_admission_before_commit"); err != nil {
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
			c.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	if err = c.fault("capture_admitted"); err != nil {
		return accepted, err
	}
	c.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}
