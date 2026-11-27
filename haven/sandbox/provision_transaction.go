package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
)

// admitInTx records one provision and its responsibilities in the caller's transaction.
// Fork uses it for every branch before committing the group allocation.
func (p *Provisioner) admitInTx(ctx context.Context, tx *sql.Tx, admission ProvisionAdmission, freeBytes int64) (operation.State, error) {
	var empty operation.State
	if err := p.verifyProvisionSources(ctx, tx, admission); err != nil {
		return empty, err
	}
	budget, err := p.checkProvisionBudget(ctx, tx, admission, freeBytes)
	if err != nil {
		return empty, err
	}
	slot, err := machine.AvailableNetworkSlot(ctx, tx)
	if err != nil {
		return empty, err
	}
	child, input := p.provisionCandidate(admission, budget, slot)
	target := admission.Target
	if budget.ReuseSlot {
		if err := inheritProvisionSlot(ctx, tx, target, &input); err != nil {
			return empty, err
		}
		if err := machine.AdmitResourceParent(ctx, tx, target.Parent, child); err != nil {
			return empty, err
		}
	}
	accepted := child.Child
	if err := operation.NewInTx(tx).RecordAdmission(ctx, operation.Admission{
		ID:        accepted.ID,
		ScopeKind: operation.ScopeTenant,
		ScopeID:   input.TenantID,
		Key:       accepted.Key,
		Request:   child.Request,
		Status:    accepted.Status,
		Result:    accepted.Result,
	}); err != nil {
		return empty, err
	}
	if err := machine.AdmitProvisionIntent(ctx, tx, machine.ProvisionIntent{
		OperationID: accepted.ID,
		Action:      child.Kind,
		Input:       input,
	}); err != nil {
		return empty, err
	}
	if err := assignProvisionSandbox(ctx, tx, admission, accepted.ID, input); err != nil {
		return empty, err
	}
	if target != nil && !budget.ReuseSlot && target.Parent != nil {
		if err := machine.AdmitResourceParent(ctx, tx, target.Parent, child); err != nil {
			return empty, err
		}
	}
	if err := machine.AdmitCandidate(ctx, tx, accepted.ID, machine.VMRecord{
		Resource: input.Resource,
	}); err != nil {
		return empty, err
	}
	if err := reserveProvisionResources(ctx, tx, accepted.ID, input, budget); err != nil {
		return empty, err
	}
	if err := p.admitProvisionActivation(ctx, tx, admission, accepted, input); err != nil {
		return empty, err
	}
	return accepted, nil
}

func (p *Provisioner) provisionCandidate(admission ProvisionAdmission, budget provisionBudget, slot int) (machine.ResourceAdmission, machine.ResourceInput) {
	request, target := admission.Request, admission.Target
	selected, restore := request.Template, request.Restore
	accepted := operation.State{
		ID:     operation.NewID("op-"),
		Key:    request.Key,
		Status: "pending",
		Result: operation.Result{
			SandboxID: operation.NewID("sandbox_"),
			VMID:      operation.NewID("vm-"),
		},
	}
	if target != nil {
		if budget.ReuseSlot {
			accepted.Result.SandboxID = target.Sandbox.ID
		} else if target.NewSandboxID != "" {
			accepted.Result.SandboxID = target.NewSandboxID
		}
	}
	resource := loom.Resource{
		VMID:         accepted.Result.VMID,
		Instance:     operation.NewID("run-"),
		Config:       selected.Config,
		Slot:         slot,
		NetworkToken: operation.NewID("net-"),
	}
	resource.Dir = filepath.Join(p.store.Directory, "vms", resource.VMID)
	resource.Disk = filepath.Join(resource.Dir, "disks", accepted.ID+".raw")
	resource.RunDir = filepath.Join(resource.Dir, "runs", resource.Instance)
	resource.ImageDir = filepath.Join(p.store.Directory, "images", resource.Config.Image[7:])
	action := "cold_start"
	if restore != nil {
		action = "clone"
		resource.Disk = filepath.Join(resource.Dir, "versions", accepted.ID, "disk.raw")
		resource.RestoreDir = filepath.Join(resource.Dir, "versions", accepted.ID, "restore")
	}
	childAdmission := machine.ResourceAdmission{
		Child:     accepted,
		Kind:      action,
		Candidate: resource.VMID,
		Request:   request.OperationRequest,
	}
	input := machine.ResourceInput{
		SlotBudget:    budget.Slot,
		DiskKey:       resource.VMID,
		SlotOperation: accepted.ID,
		RuntimeBytes:  budget.VMBytes,
		Resource:      resource,
		Image:         request.Image,
		TemplateID:    selected.ID,
		TenantID:      request.TenantID,
		SandboxID:     accepted.Result.SandboxID,
		Restore:       restore,
	}
	if restore != nil {
		input.BackingHolder = resource.VMID
	}
	return childAdmission, input
}

func inheritProvisionSlot(ctx context.Context, tx *sql.Tx, target *ProvisionTarget, input *machine.ResourceInput) error {
	current, err := LoadSandbox(ctx, tx, target.Sandbox.ID, input.TenantID)
	if err != nil {
		return err
	}
	validator, ok := target.Parent.(ProvisionTargetValidator)
	if input.Restore == nil || !ok || target.SlotOperation == "" || target.SlotHolder == "" || !reflect.DeepEqual(current, target.Sandbox) {
		return fmt.Errorf("%w: provision target ownership changed", errs.ErrConflict)
	}
	failure, err := validator.ValidateProvisionTarget(ctx, tx, ProvisionSlotClaim{
		Sandbox: current,
		Source:  *input.Restore,
		Holder:  target.SlotHolder,
	})
	if err != nil {
		return err
	}
	count, err := quota.CountMatchingCost(ctx, tx, quota.Cost{
		CostIdentity: quota.CostIdentity{
			TenantID:        input.TenantID,
			Kind:            "sandbox_slot",
			Key:             current.ID,
			SourceOperation: target.SlotOperation,
		},
		Slots: 1,
	})
	if err != nil {
		return fmt.Errorf("%w: verifying provision slot responsibility: %w", errs.ErrManualRecovery, err)
	}
	if count != 1 {
		return fmt.Errorf("%w: provision slot responsibility missing", errs.ErrManualRecovery)
	}
	input.SlotOperation = target.SlotOperation
	input.SlotAssignment = current.SlotAssignment
	input.FailureSlotDestination = failure
	return nil
}

func assignProvisionSandbox(ctx context.Context, tx *sql.Tx, admission ProvisionAdmission, operationID string, input machine.ResourceInput) error {
	target := admission.Target
	reuseSlot := target != nil && target.Sandbox.ID != ""
	provisionSource := "cold"
	if input.Restore != nil {
		provisionSource = "golden"
	}
	identity := NewSandboxBirth(admission.Request.Template, provisionSource)
	if reuseSlot {
		identity = target.Sandbox.Identity
	}
	if target != nil && target.Identity != nil {
		identity = *target.Identity
	}
	destination := ownership.Sandbox{
		Identity:        identity,
		SlotAssignment:  input.SlotAssignment,
		ID:              input.SandboxID,
		TenantID:        input.TenantID,
		OperationID:     operationID,
		VMID:            input.Resource.VMID,
		State:           ownership.StateProvisioning,
		SourceOperation: operationID,
	}
	if !reuseSlot {
		return insertSandbox(ctx, tx, destination)
	}
	if err := replaceSandbox(ctx, tx, target.Sandbox, destination); err != nil {
		return err
	}
	return quota.ReassignCostHolder(ctx, tx, quota.CostReference{
		TenantID:   input.TenantID,
		Kind:       "sandbox_slot",
		Key:        destination.ID,
		HolderKind: "active_use",
		HolderID:   target.SlotHolder,
	}, "sandbox:"+destination.ID)
}

func reserveProvisionResources(ctx context.Context, tx *sql.Tx, operationID string, input machine.ResourceInput, budget provisionBudget) error {
	resource := input.Resource
	shape := resource.Config.Shape
	if err := quota.Reserve(ctx, tx, quota.Reservation{
		Owner:     "vm:" + resource.VMID,
		Bytes:     input.RuntimeBytes,
		MemoryMiB: shape.MemoryMiB + 128,
		CPUs:      int64(shape.VCPUs),
	}); err != nil {
		return err
	}
	for _, charge := range []struct {
		kind       string
		key        string
		slots      int64
		storage    int64
		holderKind string
		holder     string
	}{
		{input.SlotBudget.Kind, input.SandboxID, input.SlotBudget.Units, 0, "active_use", "sandbox:" + input.SandboxID},
		{"pending_storage", operationID + ":resource", 0, shape.DiskMiB, "engine_dependency", operationID + ":resource"},
	} {
		if budget.ReuseSlot && charge.kind == input.SlotBudget.Kind {
			continue
		}
		if err := quota.AddCost(ctx, tx, quota.Cost{
			CostIdentity: quota.CostIdentity{
				TenantID:        input.TenantID,
				Kind:            charge.kind,
				Key:             charge.key,
				SourceOperation: operationID,
			},
			Slots:      charge.slots,
			StorageMiB: charge.storage,
		}); err != nil {
			return err
		}
		if err := quota.AddCostReference(ctx, tx, quota.CostReference{
			TenantID:   input.TenantID,
			Kind:       charge.kind,
			Key:        charge.key,
			HolderKind: charge.holderKind,
			HolderID:   charge.holder,
		}); err != nil {
			return err
		}
	}
	for _, reference := range []struct {
		kind string
		id   string
	}{
		{"vm", resource.VMID},
		{"image", resource.Config.Image},
	} {
		if err := quota.AddResourceReference(ctx, tx, quota.ResourceReference{
			Kind:       reference.kind,
			ID:         reference.id,
			HolderKind: "step",
			HolderID:   operationID + ":resource",
		}); err != nil {
			return err
		}
	}
	if input.Restore != nil {
		if err := quota.Reserve(ctx, tx, quota.Reservation{
			Owner: "restore:" + operationID,
			Bytes: budget.RestoreBytes,
		}); err != nil {
			return err
		}
		if err := machine.PinSnapshotSource(ctx, tx, input.TenantID, machine.SourceLease{
			SnapshotID:  input.Restore.Snapshot.ID,
			OperationID: operationID,
			StepKey:     "resource",
		}); err != nil {
			return err
		}
	}
	return nil
}

func (p *Provisioner) admitProvisionActivation(ctx context.Context, tx *sql.Tx, admission ProvisionAdmission, accepted operation.State, input machine.ResourceInput) error {
	claim, target := admission.Claim, admission.Target
	var activation *Settings
	if target != nil {
		activation = target.Activation
	}
	if claim != nil {
		if activation != nil {
			return errors.New("resource has two activation admissions")
		}
		activation = &claim.Settings
		if err := operation.NewInTx(tx).RecordCommandMAC(ctx, accepted.ID, claim.MAC); err != nil {
			return err
		}
	}
	if activation != nil {
		return p.activations.admitInTx(tx, accepted, input, *activation)
	}
	return nil
}
