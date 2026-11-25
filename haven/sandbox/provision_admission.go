package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/supply"
)

// AdmitCold freezes a tenant-owned template and all resource identities with its
// slot, disk budget and source reference. Delivery remains separately fenced.
func (p *Provisioner) AdmitCold(ctx context.Context, request machine.FreshRequest) (operation.State, error) {
	var empty operation.State
	if request.Key == "" || len(request.Key) > 256 || request.TenantID == "" || request.TemplateID == "" {
		return empty, fmt.Errorf("%w: tenant, template and a key of 1..256 bytes are required", errs.ErrInvalid)
	}
	operationRequest := machine.NewProvisionOperationRequest(request, nil)
	if existing, found, err := operation.New(p.store.Database).FindByIdempotencyKey(ctx, operation.Scope{
		Kind: "tenant",
		ID:   request.TenantID,
	}, request.Key, operationRequest); found || err != nil {
		if found && err == nil && !operation.IsTerminal(existing.Status) {
			p.dispatch(existing.ID)
		}
		return existing, err
	}
	selected, err := supply.NewTemplateCatalog(p.store.Database).RequireFresh(ctx, request.TenantID, request.TemplateID)
	if err != nil {
		return empty, err
	}
	if err = host.CheckConfig(&selected.Config); err != nil {
		return empty, err
	}
	if err = p.backend.ValidateHostConfig(ctx, selected.Config); err != nil {
		return empty, err
	}
	manifest, err := image.LoadManifest(ctx, p.store.Database, selected.Config.Image)
	if err != nil {
		return empty, err
	}
	if err = image.VerifyFiles(manifest, filepath.Join(p.store.Directory, "images", manifest.Digest[7:])); err != nil {
		return empty, err
	}
	return p.Admit(ctx, ProvisionAdmission{
		Request: supply.ProvisionRequest{
			TenantID:         request.TenantID,
			Key:              request.Key,
			OperationRequest: operationRequest,
			Template:         selected,
			Image:            manifest,
		},
	})
}

func (p *Provisioner) AdmitClone(ctx context.Context, request machine.CloneRequest) (operation.State, error) {
	var empty operation.State
	if request.TenantID == "" || request.Key == "" || len(request.Key) > 256 || !loom.ValidResourceID(request.SnapshotID, "snap-") {
		return empty, fmt.Errorf("%w: clone requires tenant, snapshot and key", errs.ErrInvalid)
	}
	operationRequest := machine.NewProvisionOperationRequest(request, nil)
	if existing, found, err := operation.New(p.store.Database).FindByIdempotencyKey(ctx, operation.Scope{
		Kind: "tenant",
		ID:   request.TenantID,
	}, request.Key, operationRequest); found || err != nil {
		if found && err == nil && !operation.IsTerminal(existing.Status) {
			p.dispatch(existing.ID)
		}
		return existing, err
	}
	source, err := p.proofs.Snapshots().LoadSnapshotSourceForRestore(ctx, p.store.Database, request.TenantID, request.SnapshotID)
	if err == sql.ErrNoRows {
		return empty, fmt.Errorf("%w: snapshot not found", errs.ErrNotFound)
	}
	if err != nil {
		return empty, err
	}
	config := source.Snapshot.Manifest.Config
	if err = host.CheckConfig(&config); err != nil {
		return empty, err
	}
	if err = p.backend.ValidateHostConfig(ctx, config); err != nil {
		return empty, err
	}
	manifest, err := image.LoadManifest(ctx, p.store.Database, config.Image)
	if err != nil {
		return empty, err
	}
	var frozenImage host.ImageManifest
	if err = json.Unmarshal(source.Snapshot.Manifest.Image, &frozenImage); err != nil {
		return empty, err
	}
	if !reflect.DeepEqual(manifest, frozenImage) {
		return empty, fmt.Errorf("clone image publication changed")
	}
	if err = image.VerifyFiles(manifest, filepath.Join(p.store.Directory, "images", manifest.Digest[7:])); err != nil {
		return empty, err
	}
	return p.Admit(ctx, ProvisionAdmission{
		Request: supply.ProvisionRequest{
			TenantID:         request.TenantID,
			Key:              request.Key,
			OperationRequest: operationRequest,
			Template: supply.TemplateRecord{
				TenantID: request.TenantID,
				Config:   config,
			},
			Image:   manifest,
			Restore: &source,
		},
	})
}

// Admit owns the transaction for a single provision and schedules it after acceptance.
func (p *Provisioner) Admit(ctx context.Context, admission ProvisionAdmission) (operation.State, error) {
	var empty operation.State
	free, err := loom.FreeBytes(p.store.Directory)
	if err != nil {
		return empty, err
	}
	p.storeWriteMu.Lock()
	defer p.storeWriteMu.Unlock()
	if err = p.admissionGate.Check(); err != nil {
		return empty, err
	}
	accepted, created, err := p.admitOrReplay(ctx, admission, free)
	if err != nil || operation.IsTerminal(accepted.Status) {
		return accepted, err
	}
	if claim := admission.Claim; claim != nil {
		// Activation reads host secrets from process memory. A matching retry
		// supplies them again if the daemon restarted after admission.
		p.registry.SetOperationSecrets(accepted.ID, claim.Secrets)
	}
	if created {
		if err = p.fault("admission_committed"); err != nil {
			return accepted, err
		}
	}
	p.dispatch(accepted.ID)
	return accepted, nil
}

// admitOrReplay returns created=true only after a new admission commits.
func (p *Provisioner) admitOrReplay(ctx context.Context, admission ProvisionAdmission, freeBytes int64) (operation.State, bool, error) {
	var empty operation.State
	tx, err := p.store.Database.BeginTx(ctx, nil)
	if err != nil {
		return empty, false, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	operations := operation.NewInTx(tx)
	request := admission.Request
	existing, found, err := operations.FindByIdempotencyKey(ctx, operation.Scope{
		Kind: operation.ScopeTenant,
		ID:   request.TenantID,
	}, request.Key, request.OperationRequest)
	if found && admission.Claim != nil {
		if macErr := operations.MatchCommandMAC(ctx, existing.ID, admission.Claim.MAC); macErr != nil {
			return empty, false, macErr
		}
	}
	if found || err != nil {
		return existing, false, err
	}
	accepted, err := p.admitInTx(ctx, tx, admission, freeBytes)
	if err != nil {
		return empty, false, err
	}
	if err = p.fault("admission_before_commit"); err != nil {
		return empty, false, err
	}
	if err = tx.Commit(); err != nil {
		return empty, false, err
	}
	return accepted, true, nil
}

func (p *Provisioner) dispatch(id string) {
	if p.store.ManualRecovery {
		return
	}
	p.workers.Start(id, func() error {
		if handled, err := p.directPolicies.ResumePendingRetirement(p.ctx, id); handled || err != nil {
			return err
		}
		return p.Resume(id)
	})
}

// verifyProvisionSources rechecks preflight facts inside the allocation
// transaction before writing any candidate, ownership or budget records.
func (p *Provisioner) verifyProvisionSources(ctx context.Context, tx *sql.Tx, admission ProvisionAdmission) error {
	request := admission.Request
	selected, restore := request.Template, request.Restore
	if admission.Claim != nil {
		current, err := supply.LoadOwnedTemplateInTx(ctx, tx, request.TenantID, selected.ID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, selected) {
			return fmt.Errorf("%w: template publication changed during preflight", errs.ErrConflict)
		}
	}
	provisional := false
	if admission.Target != nil {
		if declared, ok := provisionalTemplate(admission.Target.Parent); ok {
			if !reflect.DeepEqual(declared, selected) {
				return fmt.Errorf("%w: provisional resource template differs from supply intent", errs.ErrConflict)
			}
			provisional = true
		}
	}
	if restore == nil && !provisional {
		current, err := supply.LoadOwnedTemplateInTx(ctx, tx, request.TenantID, selected.ID)
		if err == nil && admission.Claim == nil {
			err = current.ValidateFresh()
		}
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, selected) {
			return fmt.Errorf("%w: template publication changed during preflight", errs.ErrConflict)
		}
	} else if restore != nil {
		current, err := p.proofs.Snapshots().LoadSnapshotSourceForRestoreInTx(ctx, tx, request.TenantID, restore.Snapshot.ID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, *restore) {
			return fmt.Errorf("%w: snapshot publication changed during preflight", errs.ErrConflict)
		}
	}
	currentImage, err := image.LoadManifestInTx(ctx, tx, selected.Config.Image)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(currentImage, request.Image) {
		return fmt.Errorf("%w: image publication changed during preflight", errs.ErrConflict)
	}
	return nil
}

// provisionBudget is the checked allocation cost, reused unchanged by the
// subsequent intent, reservation and charge writes in the same transaction.
type provisionBudget struct {
	Slot         quota.SlotBudget
	ReuseSlot    bool
	VMBytes      int64
	RestoreBytes int64
}

func (p *Provisioner) checkProvisionBudget(ctx context.Context, tx *sql.Tx, admission ProvisionAdmission, free int64) (provisionBudget, error) {
	var empty provisionBudget
	request, target := admission.Request, admission.Target
	limits, err := authorization.LoadTenantLimits(ctx, tx, request.TenantID)
	if err != nil {
		return empty, err
	}
	usage, err := quota.TenantUsage(ctx, tx, request.TenantID)
	if err != nil {
		return empty, err
	}
	if limits.MaxSandboxes < 0 || limits.MaxStorageMiB < 0 {
		return empty, fmt.Errorf("invalid tenant budget")
	}
	budget := provisionBudget{
		Slot: quota.SlotBudget{
			Kind:  "sandbox_slot",
			Units: 1,
		},
		ReuseSlot: target != nil && target.Sandbox.ID != "",
	}
	if target != nil && target.Budget != nil {
		budget.Slot = *target.Budget
	}
	if (budget.Slot.Kind != "sandbox_slot" && budget.Slot.Kind != "build_slot") || budget.Slot.Units < 0 || budget.Slot.Units > 1 {
		return empty, fmt.Errorf("%w: invalid slot budget", errs.ErrInvalid)
	}
	newSlots := budget.Slot.Units
	if budget.ReuseSlot {
		newSlots = 0
	}
	shape := request.Template.Config.Shape
	if usage.Slots > limits.MaxSandboxes || newSlots > limits.MaxSandboxes-usage.Slots || usage.StorageMiB > limits.MaxStorageMiB || shape.DiskMiB > limits.MaxStorageMiB-usage.StorageMiB {
		return empty, fmt.Errorf("%w: tenant quota exhausted", errs.ErrExhausted)
	}
	reserved, err := quota.ReservedCapacity(ctx, tx)
	if err != nil {
		return empty, err
	}
	budget.VMBytes = shape.DiskMiB << 20
	if request.Restore != nil {
		budget.VMBytes += shape.MemoryMiB << 20
		budget.RestoreBytes = (shape.MemoryMiB + shape.DiskMiB + 64) << 20
	}
	if reserved.Bytes > free || p.capacity.SafetyBytes > free-reserved.Bytes || budget.VMBytes+budget.RestoreBytes > free-reserved.Bytes-p.capacity.SafetyBytes || reserved.MemoryMiB > p.capacity.MaxMemoryMiB || shape.MemoryMiB+128 > p.capacity.MaxMemoryMiB-reserved.MemoryMiB || reserved.CPUs > int64(p.capacity.MaxVCPUs) || int64(shape.VCPUs) > int64(p.capacity.MaxVCPUs)-reserved.CPUs {
		return empty, fmt.Errorf("%w: host reservation exhausted", errs.ErrExhausted)
	}
	return budget, nil
}

func VerifyProvisionIntent(proofs machine.ResourceProofs, ctx context.Context, tx *sql.Tx, step machine.ResourceStep) (machine.VMRecord, ownership.Sandbox, operation.Result, error) {
	tenant := step.Input.TenantID
	request, result, err := operation.NewInTx(tx).LiveTenantRequestAndResult(ctx, step.OperationID, tenant)
	if err != nil {
		return machine.VMRecord{}, ownership.Sandbox{}, result, err
	}
	switch step.Action {
	case "restore":
		frozen, err := request.ResourceFor("restore")
		if err != nil {
			return machine.VMRecord{}, ownership.Sandbox{}, result, err
		}
		if step.Input.Restore == nil || frozen.TenantID != tenant || frozen.SandboxID != step.Input.SandboxID || frozen.SnapshotID != step.Input.Restore.Snapshot.ID || frozen.ExpectedInstance != step.ExpectedInstance || frozen.StopOperationID != step.Input.StopOperation {
			return machine.VMRecord{}, ownership.Sandbox{}, result, fmt.Errorf("restore request differs from frozen predecessor")
		}
		stop, err := machine.LoadStop(ctx, tx, step.Input.StopOperation)
		if err != nil {
			return machine.VMRecord{}, ownership.Sandbox{}, result, err
		}
		if stop.Status != "succeeded" || stop.Phase != "complete" || len(step.Input.Ancestors) == 0 || stop.Input.SourceOperation != step.Input.Ancestors[len(step.Input.Ancestors)-1].OperationID || stop.Input.Request.ExpectedInstance != step.ExpectedInstance {
			return machine.VMRecord{}, ownership.Sandbox{}, result, fmt.Errorf("restore stop history changed")
		}
	case "clone":
		frozen, err := request.ResourceFor("clone")
		if err != nil {
			return machine.VMRecord{}, ownership.Sandbox{}, result, err
		}
		if step.Input.Restore == nil || frozen.TenantID != tenant || frozen.SnapshotID != step.Input.Restore.Snapshot.ID {
			return machine.VMRecord{}, ownership.Sandbox{}, result, fmt.Errorf("clone request differs from frozen source")
		}
	case "cold_start":
		frozen, err := request.ResourceFor("claim")
		if err != nil {
			return machine.VMRecord{}, ownership.Sandbox{}, result, err
		}
		if frozen.TenantID != tenant || frozen.TemplateID != step.Input.TemplateID {
			return machine.VMRecord{}, ownership.Sandbox{}, result, fmt.Errorf("cold request differs from frozen step")
		}
	default:
		return machine.VMRecord{}, ownership.Sandbox{}, result, fmt.Errorf("unknown provision action %q", step.Action)
	}
	if result.SandboxID != step.Input.SandboxID || result.VMID != step.Candidate {
		return machine.VMRecord{}, ownership.Sandbox{}, result, fmt.Errorf("cold result destination changed")
	}
	record, err := LoadSandbox(ctx, tx, step.Input.SandboxID, tenant)
	if err != nil {
		return machine.VMRecord{}, record, result, err
	}
	if record.OperationID != step.OperationID || record.SourceOperation != step.OperationID || record.VMID != step.Candidate || record.State != ownership.StateProvisioning {
		return machine.VMRecord{}, record, result, fmt.Errorf("cold sandbox destination changed")
	}
	currentMachine, instance, owner, err := machine.LoadVMInTx(ctx, tx, step)
	if err != nil {
		return currentMachine, record, result, err
	}
	if owner != step.OperationID || currentMachine.Deleting || instance != "" && !machine.ExpectedCurrentInstance(step, instance) {
		return currentMachine, record, result, fmt.Errorf("cold VM ownership changed")
	}
	if _, err = proofs.GenerationHistory(ctx, tx, step); err != nil {
		return currentMachine, record, result, err
	}
	if step.Action == "cold_start" {
		if err = supply.RequireTemplateOwner(ctx, tx, step.Input.TemplateID, tenant); err != nil {
			return currentMachine, record, result, err
		}
	} else {
		if step.State.RestoreBlocked {
			return currentMachine, record, result, fmt.Errorf("%w: restore blocked; explicit cleanup required", errs.ErrManualRecovery)
		}
		if err = proofs.Snapshots().RestoreRelations(ctx, tx, step); err != nil {
			return currentMachine, record, result, err
		}
	}
	manifest, err := image.LoadManifestInTx(ctx, tx, currentMachine.Resource.Config.Image)
	if err != nil || !reflect.DeepEqual(manifest, step.Input.Image) {
		return currentMachine, record, result, fmt.Errorf("image publication proof changed: %v", err)
	}
	if err = machine.VerifyInstance(ctx, tx, step.OperationID, currentMachine.Resource, nil); err != nil {
		return currentMachine, record, result, err
	}
	if err = machine.VerifyVersion(ctx, tx, step); err != nil {
		return currentMachine, record, result, err
	}
	shape := currentMachine.Resource.Config.Shape
	vmBytes := step.Input.RuntimeBytes
	if count, err := quota.CountMatchingReservation(ctx, tx, quota.Reservation{
		Owner:     "vm:" + step.Candidate,
		Bytes:     vmBytes,
		MemoryMiB: shape.MemoryMiB + 128,
		CPUs:      int64(shape.VCPUs),
	}); err != nil || count != 1 {
		return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
	}
	for _, charge := range []struct {
		cost       quota.Cost
		holderKind string
		holderID   string
	}{
		{quota.Cost{
			CostIdentity: quota.CostIdentity{
				TenantID:        tenant,
				Kind:            "pending_storage",
				Key:             step.OperationID + ":resource",
				SourceOperation: step.OperationID,
			},
			StorageMiB: shape.DiskMiB,
		}, "engine_dependency", step.OperationID + ":resource"},
		{quota.Cost{
			CostIdentity: quota.CostIdentity{
				TenantID:        tenant,
				Kind:            step.Input.SlotBudget.Kind,
				Key:             record.ID,
				SourceOperation: step.Input.SlotOperation,
			},
			Slots: step.Input.SlotBudget.Units,
		}, "active_use", "sandbox:" + record.ID},
	} {
		if count, err := quota.CountMatchingCost(ctx, tx, charge.cost); err != nil || count != 1 {
			return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
		}
		if count, err := quota.CountCostReference(ctx, tx, quota.CostReference{
			TenantID:   charge.cost.TenantID,
			Kind:       charge.cost.Kind,
			Key:        charge.cost.Key,
			HolderKind: charge.holderKind,
			HolderID:   charge.holderID,
		}); err != nil || count != 1 {
			return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
		}
	}
	for _, reference := range []quota.ResourceReference{
		{
			Kind:       "vm",
			ID:         step.Candidate,
			HolderKind: "step",
			HolderID:   step.OperationID + ":resource",
		},
		{
			Kind:       "image",
			ID:         currentMachine.Resource.Config.Image,
			HolderKind: "step",
			HolderID:   step.OperationID + ":resource",
		},
	} {
		if count, err := quota.CountResourceReference(ctx, tx, reference); err != nil || count != 1 {
			return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
		}
	}
	return currentMachine, record, result, nil
}
