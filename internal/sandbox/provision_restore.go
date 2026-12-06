package sandbox

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

// AdmitRestore admits a direct resource restore of an undelivered stopped VM.
func (p *Provisioner) AdmitRestore(ctx context.Context, request machine.RestoreRequest) (workflow.State, error) {
	var empty workflow.State
	if request.TenantID == "" || request.SandboxID == "" || request.Key == "" || len(request.Key) > 256 || !storage.ValidResourceID(request.SnapshotID, "snap-") || !storage.ValidResourceID(request.ExpectedInstance, "run-") || !storage.ValidResourceID(request.StopOperationID, "op-") {
		return empty, fmt.Errorf("%w: restore requires scoped snapshot, stopped instance, stop proof and key", errs.ErrInvalid)
	}
	operationRequest := machine.NewProvisionOperationRequest(request, nil)
	if existing, found, err := workflow.NewRepository(p.store.Database).FindByIdempotencyKey(ctx, workflow.Scope{
		Kind: "tenant",
		ID:   request.TenantID,
	}, request.Key, operationRequest); found || err != nil {
		if found && err == nil && !workflow.IsTerminal(existing.Status) {
			p.dispatcher.Dispatch(existing.ID)
		}
		return existing, err
	}
	source, err := p.proofs.Snapshots().LoadSnapshotSourceForRestore(ctx, p.store.Database, request.TenantID, request.SnapshotID)
	if err != nil {
		return empty, err
	}
	return p.admitRestore(ctx, request, trustedResourceSnapshot(source), nil)
}

// Rollback reaches this admission only when its frozen restore child is absent.
// A direct restore has already checked replay before loading its trusted source.
func (p *Provisioner) admitRestore(ctx context.Context, request machine.RestoreRequest, restore *SnapshotAdmission, parent *lifecycleAdmission) (workflow.State, error) {
	var empty workflow.State
	source := restore.source
	if source.Snapshot.ID != request.SnapshotID || source.Snapshot.TenantID != request.TenantID || source.Snapshot.Manifest == nil {
		return empty, fmt.Errorf("%w: restore differs from its frozen source", errs.ErrManualRecovery)
	}
	if err := p.backend.ValidateHostConfig(ctx, source.Snapshot.Manifest.Config); err != nil {
		return empty, err
	}
	manifest, err := image.LoadManifest(ctx, p.store.Database, source.Snapshot.Manifest.Config.Image)
	if err != nil {
		return empty, err
	}
	if err = image.VerifyManifestFiles(manifest, p.store.Directory); err != nil {
		return empty, err
	}
	free, err := fsutil.FreeBytes(p.store.Directory)
	if err != nil {
		return empty, err
	}
	var (
		accepted workflow.State
		replayed workflow.State
		created  bool
	)
	if err = store.WithWriteTxIf(ctx, p.store.Database, p.admissionGate.Check, func(tx *sql.Tx) error {
		operationRequest := machine.NewProvisionOperationRequest(request, nil)
		if existing, found, err := workflow.NewRepositoryInTx(tx).FindByIdempotencyKey(ctx, workflow.Scope{
			Kind: "tenant",
			ID:   request.TenantID,
		}, request.Key, operationRequest); found || err != nil {
			if err != nil {
				replayed = existing
				return err
			}
			accepted = existing
			return nil
		}
		currentImage, err := image.LoadManifestInTx(ctx, tx, manifest.Digest)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(currentImage, manifest) {
			return fmt.Errorf("%w: image publication changed during preflight", errs.ErrConflict)
		}
		if err = restore.Verify(ctx, tx, p.proofs.Snapshots(), request.TenantID); err != nil {
			return err
		}
		destination, err := LoadSandbox(ctx, tx, request.SandboxID, request.TenantID)
		if err != nil {
			return err
		}
		if err = machine.AllocationCleanupFence(ctx, tx, destination.VMID, parent); err != nil {
			return err
		}
		if (destination.State != "provisioning" && (parent == nil || parent.Input.Command.Action != "rollback" || destination.State != "running")) || destination.Instance != request.ExpectedInstance {
			return fmt.Errorf("restore requires original undelivered stopped sandbox")
		}
		prior, err := machine.LoadResourceStep(ctx, tx, destination.SourceOperation)
		if err != nil {
			return err
		}
		if err = p.proofs.VerifyGeneration(ctx, tx, prior); err != nil {
			return err
		}
		if _, err = p.proofs.GenerationHistory(ctx, tx, prior); err != nil {
			return err
		}
		stopped, err := LoadStop(ctx, tx, request.StopOperationID)
		if err != nil {
			return err
		}
		if stopped.Status != "succeeded" || stopped.Phase != "complete" || stopped.Input.SourceOperation != prior.OperationID || stopped.Input.SourceHash != prior.Hash || stopped.Input.Request.ExpectedInstance != request.ExpectedInstance || stopped.Input.Request.TenantID != request.TenantID || stopped.Input.Request.SandboxID != destination.ID {
			return fmt.Errorf("restore stop proof differs from current generation")
		}
		currentOwnership, err := machine.LoadVM(ctx, tx, prior)
		if err != nil {
			return err
		}
		currentMachine, current, owner := currentOwnership.Record, currentOwnership.Instance, currentOwnership.Owner
		if owner != "" || currentOwnership.State != "stopped" || current != request.ExpectedInstance || current != prior.State.Witness || !currentMachine.Verified || currentMachine.AgentReady || currentMachine.Deleting {
			return fmt.Errorf("restore current stopped ownership changed")
		}
		config := source.Snapshot.Manifest.Config
		if !reflect.DeepEqual(currentMachine.Resource.Config.Shape, config.Shape) || currentMachine.Resource.Config.Image != config.Image {
			return fmt.Errorf("restore target shape/image mismatch")
		}
		owners, err := CountVMOwnerHolders(ctx, tx, prior.Candidate)
		if err != nil {
			return err
		}
		generations, err := machine.RetainedGenerationCount(ctx, tx, prior.Candidate)
		if err != nil {
			return err
		}
		if owners != 1 || generations != 1+int64(len(prior.Input.Ancestors)) {
			return fmt.Errorf("restore target has unrecorded resource users or versions")
		}
		limits, err := tenant.LoadLimits(ctx, tx, request.TenantID)
		if err != nil {
			return err
		}
		usage, err := tenant.FundedUsage(ctx, tx, request.TenantID)
		if err != nil {
			return err
		}
		shape := config.Shape
		if limits.MaxSandboxes < 0 || limits.MaxStorageMiB < 0 || usage.Slots > limits.MaxSandboxes || usage.StorageMiB > limits.MaxStorageMiB || shape.DiskMiB > limits.MaxStorageMiB-usage.StorageMiB {
			return fmt.Errorf("%w: restore tenant peak quota exhausted", errs.ErrExhausted)
		}
		held, err := store.HostUsage(ctx, tx)
		if err != nil {
			return err
		}
		reserve := (shape.MemoryMiB + shape.DiskMiB + 64) << 20
		if !held.FitsDisk(free, p.capacity.SafetyBytes, reserve) {
			return fmt.Errorf("%w: restore host peak budget exhausted", errs.ErrExhausted)
		}
		admitted := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SandboxID:  destination.ID,
				VMID:       prior.Candidate,
				SnapshotID: request.SnapshotID,
			},
		}
		resource := prior.Input.Resource
		resource.Instance = workflow.NewID("run-")
		resource.Config = config
		resource.RunDir = filepath.Join(resource.Dir, "runs", resource.Instance)
		resource.RestoreDir = filepath.Join(resource.Dir, "versions", admitted.ID, "restore")
		resource.Disk = filepath.Join(resource.Dir, "versions", admitted.ID, "disk.raw")
		ancestors := append([]workflow.StepInputRef(nil), prior.Input.Ancestors...)
		ancestors = append(ancestors, workflow.StepInputRef{
			OperationID: prior.OperationID,
			InputHash:   prior.Hash,
		})
		budget, err := p.currentSlotBudget(ctx, tx, destination, prior)
		if err != nil {
			return err
		}
		input := machine.ResourceInput{
			SlotAssignment: destination.SlotAssignment,
			SlotBudget:     budget,
			Resource:       resource,
			Image:          manifest,
			TenantID:       request.TenantID,
			SandboxID:      destination.ID,
			Restore:        &source,
			Ancestors:      ancestors,
			DiskKey:        admitted.ID,
			SlotOperation:  prior.Input.SlotOperation,
			RuntimeBytes:   prior.Input.RuntimeBytes,
			BackingHolder:  admitted.ID,
			StopOperation:  request.StopOperationID,
		}
		if err = parent.AdmitResource(ctx, tx, machine.ResourceAdmission{
			Child:     admitted,
			Kind:      "restore",
			Candidate: resource.VMID,
			Request:   operationRequest,
		}); err != nil {
			return err
		}
		previous := destination
		currentMachine = machine.VMRecord{
			Resource: resource,
		}
		destination.State = "provisioning"
		destination.OperationID = admitted.ID
		destination.SourceOperation = admitted.ID
		destination.Instance = ""
		if err = workflow.NewRepositoryInTx(tx).RecordAdmission(ctx, workflow.Admission{
			ID:        admitted.ID,
			ScopeKind: "tenant",
			ScopeID:   request.TenantID,
			Key:       request.Key,
			Request:   operationRequest,
			Result:    admitted.Result,
		}); err != nil {
			return err
		}
		if err = admitProvisionIntent(ctx, tx, provisionIntent{
			OperationID:      admitted.ID,
			Action:           "restore",
			ExpectedInstance: request.ExpectedInstance,
			Input:            input,
		}); err != nil {
			return err
		}
		if err = machine.ClaimRestoreGeneration(ctx, tx, machine.RestoreGenerationClaim{
			ExpectedInstance: request.ExpectedInstance,
			OperationID:      admitted.ID,
			VM:               currentMachine,
		}); err != nil {
			return err
		}
		if err = replaceSandbox(ctx, tx, previous, destination); err != nil {
			return err
		}
		if err = machine.RetainGenerationIntent(ctx, tx, admitted.ID, currentMachine); err != nil {
			return err
		}
		if err = store.SetStepHostCharge(ctx, tx, admitted.ID, "resource", store.HostBound{
			Bytes: reserve,
		}); err != nil {
			return err
		}
		if err = tenant.AddCost(ctx, tx, tenant.Cost{
			CostIdentity: tenant.CostIdentity{
				TenantID:        request.TenantID,
				Kind:            "pending_storage",
				Key:             admitted.ID + ":resource",
				SourceOperation: admitted.ID,
			},
			StorageMiB: shape.DiskMiB,
		}); err != nil {
			return err
		}
		if err = machine.PinSnapshotSource(ctx, tx, machine.SourceLease{
			SnapshotID:  request.SnapshotID,
			OperationID: admitted.ID,
			StepKey:     "resource",
		}); err != nil {
			return err
		}
		if err = p.fault("restore_admission_before_commit"); err != nil {
			return err
		}
		accepted = admitted
		created = true
		return nil
	}); err != nil {
		return replayed, err
	}
	if !created {
		if !workflow.IsTerminal(accepted.Status) {
			p.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	if err = p.fault("restore_admitted"); err != nil {
		return accepted, err
	}
	p.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}

func (p *Provisioner) currentSlotBudget(ctx context.Context, tx *sql.Tx, record SandboxRecord, source machine.ResourceStep) (tenant.SlotBudget, error) {
	if record.SlotAssignment == nil {
		if source.Input.SlotAssignment != nil {
			return tenant.SlotBudget{}, fmt.Errorf("%w: current slot assignment proof missing", errs.ErrManualRecovery)
		}
		return source.Input.SlotBudget, nil
	}
	if p.warmCustody == nil {
		return tenant.SlotBudget{}, fmt.Errorf("%w: warm slot assignment lacks warm custody authority", errs.ErrManualRecovery)
	}
	return p.warmCustody.SlotBudgetInTx(ctx, tx, record, source)
}
