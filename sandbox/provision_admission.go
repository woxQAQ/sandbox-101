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
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
	"github.com/woxQAQ/haven/types"
)

// AdmitCold freezes an image digest and shape with all resource identities,
// the slot, disk budget and source reference. Delivery remains separately fenced.
func (p *Provisioner) AdmitCold(ctx context.Context, request machine.FreshRequest) (operation.State, error) {
	var empty operation.State
	if request.Key == "" || len(request.Key) > 256 || request.TenantID == "" || request.Image == "" {
		return empty, fmt.Errorf("%w: tenant, image and a key of 1..256 bytes are required", errs.ErrInvalid)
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
	spec := supply.ProvisionSpec{
		TenantID: request.TenantID,
		Image:    request.Image,
		Shape:    request.Shape,
	}
	var err error
	if err = spec.ValidateConfig(); err != nil {
		return empty, fmt.Errorf("%w: %s", errs.ErrInvalid, err)
	}
	config := spec.Config()
	if err = host.CheckConfig(&config); err != nil {
		return empty, err
	}
	if err = p.backend.ValidateHostConfig(ctx, config); err != nil {
		return empty, err
	}
	manifest, err := image.LoadManifest(ctx, p.store.Database, spec.Image)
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
			Spec:             spec,
			Image:            manifest,
		},
	})
}

// AdmitClone admits a trusted resource clone in the tenant's scope. Public snapshot
// claims enter through Sandboxes.AdmitClaim and carry ClaimAdmission into the write transaction.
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
			Spec: supply.ProvisionSpec{
				TenantID:   request.TenantID,
				Image:      config.Image,
				Shape:      config.Shape,
				SnapshotID: source.Snapshot.ID,
			},
			Image: manifest,
		},
		Restore: trustedResourceSnapshot(source),
	})
}

// Admit owns the transaction for a single provision and schedules it after acceptance.
func (p *Provisioner) Admit(ctx context.Context, admission ProvisionAdmission) (operation.State, error) {
	var empty operation.State
	free, err := loom.FreeBytes(p.store.Directory)
	if err != nil {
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
	var (
		accepted operation.State
		replayed operation.State
		created  bool
	)
	if err := store.WithWriteTxIf(ctx, p.store.Database, p.admissionGate.Check, func(tx *sql.Tx) error {
		operations := operation.NewInTx(tx)
		request := admission.Request
		existing, found, err := operations.FindByIdempotencyKey(ctx, operation.Scope{
			Kind: operation.ScopeTenant,
			ID:   request.TenantID,
		}, request.Key, request.OperationRequest)
		if found && admission.Claim != nil {
			if macErr := operations.MatchCallerRole(ctx, existing.ID, admission.Claim.CallerRole); macErr != nil {
				return macErr
			}
		}
		if found || err != nil {
			if err != nil {
				replayed = existing
				return err
			}
			accepted = existing
			return nil
		}
		if err = p.verifyProvisionSources(ctx, tx, admission); err != nil {
			return err
		}
		budget, err := p.checkProvisionBudget(ctx, tx, admission, freeBytes)
		if err != nil {
			return err
		}
		admitted, err := p.admitInTx(ctx, tx, admission, budget)
		if err != nil {
			return err
		}
		if err = p.fault("admission_before_commit"); err != nil {
			return err
		}
		accepted = admitted
		created = true
		return nil
	}); err != nil {
		return replayed, false, err
	}
	return accepted, created, nil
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
	if admission.Restore != nil {
		if err := admission.Restore.verify(ctx, tx, p.proofs.Snapshots(), admission.Request.TenantID); err != nil {
			return err
		}
	}
	return verifyProvisionMaterials(ctx, tx, admission)
}

// verifyProvisionMaterials binds the spec and image to the verified source in
// both single allocation and prepaid fork transactions.
func verifyProvisionMaterials(ctx context.Context, tx *sql.Tx, admission ProvisionAdmission) error {
	request := admission.Request
	spec := request.Spec
	if admission.Target != nil {
		if declared, ok := provisionalSpec(admission.Target.Parent); ok && !reflect.DeepEqual(declared, spec) {
			return fmt.Errorf("%w: provisional resource spec differs from supply intent", errs.ErrConflict)
		}
	}
	if (spec.SnapshotID != "") != (admission.Restore != nil) || spec.TenantID != request.TenantID {
		return fmt.Errorf("%w: provision spec differs from its source scope", errs.ErrConflict)
	}
	if admission.Restore != nil {
		restore := admission.Restore.source
		if spec.SnapshotID != restore.Snapshot.ID || !restore.Snapshot.Manifest.Config.Equal(spec.Config()) {
			return fmt.Errorf("%w: clone spec differs from its restore source", errs.ErrConflict)
		}
	}
	currentImage, err := image.LoadManifestInTx(ctx, tx, spec.Image)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(currentImage, request.Image) {
		return fmt.Errorf("%w: image publication changed during preflight", errs.ErrConflict)
	}
	return nil
}

// provisionBudget describes the rows one provision must fund. Both fresh
// admission and a fork's prepaid batch use the same runtime and copy bounds.
type provisionBudget struct {
	Slot         quota.SlotBudget
	Runtime      quota.HostBound
	ReuseSlot    bool
	StorageMiB   int64
	RestoreBytes int64
}

func newProvisionBudget(shape types.Shape, restore bool) provisionBudget {
	budget := provisionBudget{
		Slot: quota.SlotBudget{
			Kind:  "sandbox_slot",
			Units: 1,
		},
		StorageMiB: shape.DiskMiB,
		Runtime: quota.HostBound{
			Bytes:     shape.DiskMiB << 20,
			MemoryMiB: shape.MemoryMiB + 128,
			CPUs:      int64(shape.VCPUs),
		},
	}
	if restore {
		budget.Runtime.Bytes += shape.MemoryMiB << 20
		budget.RestoreBytes = (shape.MemoryMiB + shape.DiskMiB + 64) << 20
	}
	return budget
}

func (budget provisionBudget) hostPeak(count int64) quota.HostBound {
	return quota.HostBound{
		Bytes:     count * (budget.Runtime.Bytes + budget.RestoreBytes),
		MemoryMiB: count * budget.Runtime.MemoryMiB,
		CPUs:      count * budget.Runtime.CPUs,
	}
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
	budget := newProvisionBudget(request.Spec.Shape, admission.Restore != nil)
	budget.ReuseSlot = target != nil && target.Sandbox.ID != ""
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
	if usage.Slots > limits.MaxSandboxes || newSlots > limits.MaxSandboxes-usage.Slots || usage.StorageMiB > limits.MaxStorageMiB || budget.StorageMiB > limits.MaxStorageMiB-usage.StorageMiB {
		return empty, fmt.Errorf("%w: tenant quota exhausted", errs.ErrExhausted)
	}
	reserved, err := quota.HostUsage(ctx, tx)
	if err != nil {
		return empty, err
	}
	if !p.capacity.Fits(free, reserved, budget.hostPeak(1)) {
		return empty, fmt.Errorf("%w: host budget exhausted", errs.ErrExhausted)
	}
	return budget, nil
}

func verifyProvisionIntent(proofs machine.ResourceProofs, ctx context.Context, tx *sql.Tx, step machine.ResourceStep) (machine.VMRecord, ownership.SandboxRecord, operation.Result, error) {
	tenant := step.Input.TenantID
	request, result, err := operation.NewInTx(tx).LiveTenantRequestAndResult(ctx, step.OperationID, tenant)
	if err != nil {
		return machine.VMRecord{}, ownership.SandboxRecord{}, result, err
	}
	switch step.Action {
	case "restore":
		frozen, err := request.ResourceFor("restore")
		if err != nil {
			return machine.VMRecord{}, ownership.SandboxRecord{}, result, err
		}
		if step.Input.Restore == nil || frozen.TenantID != tenant || frozen.SandboxID != step.Input.SandboxID || frozen.SnapshotID != step.Input.Restore.Snapshot.ID || frozen.ExpectedInstance != step.ExpectedInstance || frozen.StopOperationID != step.Input.StopOperation {
			return machine.VMRecord{}, ownership.SandboxRecord{}, result, fmt.Errorf("restore request differs from frozen predecessor")
		}
		stop, err := machine.LoadStop(ctx, tx, step.Input.StopOperation)
		if err != nil {
			return machine.VMRecord{}, ownership.SandboxRecord{}, result, err
		}
		if stop.Status != "succeeded" || stop.Phase != "complete" || len(step.Input.Ancestors) == 0 || stop.Input.SourceOperation != step.Input.Ancestors[len(step.Input.Ancestors)-1].OperationID || stop.Input.Request.ExpectedInstance != step.ExpectedInstance {
			return machine.VMRecord{}, ownership.SandboxRecord{}, result, fmt.Errorf("restore stop history changed")
		}
	case "clone":
		frozen, err := request.ResourceFor("clone")
		if err != nil {
			return machine.VMRecord{}, ownership.SandboxRecord{}, result, err
		}
		if step.Input.Restore == nil || frozen.TenantID != tenant || frozen.SnapshotID != step.Input.Restore.Snapshot.ID {
			return machine.VMRecord{}, ownership.SandboxRecord{}, result, fmt.Errorf("clone request differs from frozen source")
		}
	case "cold_start":
		frozen, err := request.ResourceFor("claim")
		if err != nil {
			return machine.VMRecord{}, ownership.SandboxRecord{}, result, err
		}
		if frozen.TenantID != tenant || frozen.Image != step.Input.Resource.Config.Image || frozen.Shape != step.Input.Resource.Config.Shape {
			return machine.VMRecord{}, ownership.SandboxRecord{}, result, fmt.Errorf("cold request differs from frozen step")
		}
	default:
		return machine.VMRecord{}, ownership.SandboxRecord{}, result, fmt.Errorf("unknown provision action %q", step.Action)
	}
	if result.SandboxID != step.Input.SandboxID || result.VMID != step.Candidate {
		return machine.VMRecord{}, ownership.SandboxRecord{}, result, fmt.Errorf("cold result destination changed")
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
	if step.Action != "cold_start" {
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
	if count, err := machine.CountVMHostCharge(ctx, tx, step.Candidate, quota.HostBound{
		Bytes:     vmBytes,
		MemoryMiB: shape.MemoryMiB + 128,
		CPUs:      int64(shape.VCPUs),
	}); err != nil || count != 1 {
		return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
	}
	for _, charge := range []struct {
		cost   quota.Cost
		holder machine.CostHolder
	}{
		{quota.Cost{
			CostIdentity: quota.CostIdentity{
				TenantID:        tenant,
				Kind:            "pending_storage",
				Key:             step.OperationID + ":resource",
				SourceOperation: step.OperationID,
			},
			StorageMiB: shape.DiskMiB,
		}, machine.CostHolder{
			Kind: "engine_dependency",
			ID:   step.OperationID + ":resource",
		}},
		{quota.Cost{
			CostIdentity: quota.CostIdentity{
				TenantID:        tenant,
				Kind:            step.Input.SlotBudget.Kind,
				Key:             record.ID,
				SourceOperation: step.Input.SlotOperation,
			},
			Slots: step.Input.SlotBudget.Units,
		}, machine.CostHolder{
			Kind: "active_use",
			ID:   "sandbox:" + record.ID,
		}},
	} {
		if count, err := quota.CountMatchingCost(ctx, tx, charge.cost); err != nil || count != 1 {
			return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
		}
		if count, err := machine.CountCostHolder(ctx, tx, charge.cost.CostIdentity, charge.holder); err != nil || count != 1 {
			return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
		}
	}
	if count, err := machine.CountGenerationHolder(ctx, tx, step.Candidate, step.OperationID); err != nil || count != 1 {
		return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
	}
	if count, err := machine.CountStepImageHolder(ctx, tx, step.OperationID, currentMachine.Resource.Config.Image); err != nil || count != 1 {
		return currentMachine, record, result, fmt.Errorf("cold responsibility proof missing: %v", err)
	}
	return currentMachine, record, result, nil
}
