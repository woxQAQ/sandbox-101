package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/loom/host"
	operation "github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

// ResourceProofs verifies retained generations against their immutable birth
// records. Current VM ownership never supplies a missing historical witness.
type ResourceProofs struct {
	snapshots    SnapshotProofs
	collaborator SandboxCollaborator
}

func NewResourceProofs(snapshots SnapshotProofs, collaborator SandboxCollaborator) ResourceProofs {
	return ResourceProofs{
		snapshots:    snapshots,
		collaborator: collaborator,
	}
}

// Activation validates the complete frozen activation before exposing its
// resource linkage. The borrowed DBTX is not statically read-only: the
// collaborator func must not write, commit, dispatch work, or capture a
// running App.
func (proofs ResourceProofs) Activation(ctx context.Context, query store.DBTX, id string) (ActivationProof, error) {
	if proofs.collaborator.ReadActivationProof == nil {
		return ActivationProof{}, fmt.Errorf("%w: activation history reader is required", errs.ErrManualRecovery)
	}
	return proofs.collaborator.ReadActivationProof(ctx, query, id)
}

// Snapshots returns the same read-only history verifier used for generation proofs.
func (proofs ResourceProofs) Snapshots() SnapshotProofs {
	return proofs.snapshots
}

func (proofs ResourceProofs) GenerationHistory(ctx context.Context, tx *sql.Tx, step ResourceStep) ([]ResourceStep, error) {
	return proofs.GenerationHistoryAt(ctx, tx, step, CostHolder{
		Kind: "active_use",
		ID:   "sandbox:" + step.Input.SandboxID,
	})
}

func (proofs ResourceProofs) GenerationHistoryAt(ctx context.Context, tx *sql.Tx, step ResourceStep, holder CostHolder) ([]ResourceStep, error) {
	seen := map[string]bool{
		step.OperationID: true,
	}
	var history []ResourceStep
	for index, reference := range step.Input.Ancestors {
		if seen[reference.OperationID] {
			return nil, fmt.Errorf("cyclic or duplicate generation history")
		}
		seen[reference.OperationID] = true
		prior, err := LoadResourceStepInTx(ctx, tx, reference.OperationID)
		if err != nil {
			return nil, err
		}
		if !slices.Equal(prior.Input.Ancestors, step.Input.Ancestors[:index]) {
			return nil, fmt.Errorf("generation history prefix changed")
		}
		if prior.Hash != reference.InputHash || prior.Status != "succeeded" || prior.State.Phase != "complete" {
			return nil, fmt.Errorf("generation history reference differs from its completed step")
		}
		if prior.State.Witness == "" || prior.State.Witness != prior.Input.Resource.Instance {
			return nil, fmt.Errorf("retained generation lacks its instance witness")
		}
		if prior.Candidate != step.Candidate || prior.Input.SandboxID != step.Input.SandboxID || prior.Input.TenantID != step.Input.TenantID {
			return nil, fmt.Errorf("generation history crosses a VM, sandbox or tenant boundary")
		}
		previous, current := prior.Input.Resource, step.Input.Resource
		if previous.Config.Image != current.Config.Image || previous.Config.Shape != current.Config.Shape {
			return nil, fmt.Errorf("generation image or shape changed")
		}
		if previous.NetworkToken != current.NetworkToken || previous.Slot != current.Slot {
			return nil, fmt.Errorf("generation network allocation changed")
		}
		if prior.Input.RuntimeBytes != step.Input.RuntimeBytes || prior.Input.SlotOperation != step.Input.SlotOperation {
			return nil, fmt.Errorf("generation runtime reservation or slot operation changed")
		}
		if err = proofs.VerifyGenerationAt(ctx, tx, prior, holder); err != nil {
			return nil, err
		}
		history = append(history, prior)
	}
	return history, nil
}

func (proofs ResourceProofs) VerifyGeneration(ctx context.Context, tx *sql.Tx, source ResourceStep) error {
	return proofs.VerifyGenerationAt(ctx, tx, source, CostHolder{
		Kind: "active_use",
		ID:   "sandbox:" + source.Input.SandboxID,
	})
}

func (proofs ResourceProofs) VerifyGenerationAt(ctx context.Context, tx *sql.Tx, source ResourceStep, holder CostHolder) error {
	if err := proofs.snapshots.ValidateResource(source); err != nil {
		return err
	}
	if source.Status != "succeeded" || source.State.Witness != source.Input.Resource.Instance || source.State.Observation == nil || source.State.DiskIdentity == nil {
		return fmt.Errorf("completed generation lacks historical witness")
	}

	if err := VerifyVersion(ctx, tx, source); err != nil {
		return err
	}
	if err := VerifyInstance(ctx, tx, source.OperationID, source.Input.Resource, source.State.Observation); err != nil {
		return err
	}
	disk := quota.CostIdentity{
		TenantID:        source.Input.TenantID,
		Kind:            "vm_disk",
		Key:             source.Input.DiskKey,
		SourceOperation: source.OperationID,
	}
	count, err := quota.CountStorageCost(ctx, tx, disk, source.Input.Resource.Config.Shape.DiskMiB)
	if err != nil || count != 1 {
		return fmt.Errorf("retained generation disk responsibility missing: %v", err)
	}
	count, err = CountCostHolder(ctx, tx, disk, holder)
	if err != nil || count != 1 {
		return fmt.Errorf("retained generation disk custody changed: %v", err)
	}
	if source.Input.Restore != nil {
		return proofs.snapshots.RestoreRelations(ctx, tx, source)
	}
	return nil
}

func (proofs ResourceProofs) CleanupGenerations(ctx context.Context, tx *sql.Tx, source ResourceStep, holder CostHolder) ([]ResourceStep, error) {
	history, err := proofs.GenerationHistoryAt(ctx, tx, source, holder)
	if err != nil {
		return nil, err
	}
	return append(history, source), nil
}

func ValidateResourceStep(stateDirectory string, step ResourceStep) error {
	r := step.Input.Resource
	if err := host.CheckConfig(&r.Config); err != nil {
		return err
	}
	source := step.OperationID
	if step.Action == "release" {
		source = step.Input.SourceOperation
	}
	if (step.Action != "cold_start" && step.Action != "clone" && step.Action != "restore" && step.Action != "release") || !loom.ValidResourceID(source, "op-") || !loom.ValidResourceID(r.VMID, "vm-") || !loom.ValidResourceID(r.Instance, "run-") || !loom.ValidResourceID(r.NetworkToken, "net-") || r.Slot < 1 || r.Slot >= 32768 {
		return fmt.Errorf("unsupported or incomplete resource step identity")
	}
	if ((step.Action == "cold_start" || step.Action == "clone") && step.ExpectedInstance != "") || (step.Action == "release" && step.ExpectedInstance != r.Instance) || (!operation.IsTerminal(step.Status) && step.State.Witness != "") {
		return fmt.Errorf("step instance condition or historical witness is inconsistent")
	}
	if step.Action == "restore" && (step.ExpectedInstance == "" || step.ExpectedInstance == r.Instance || len(step.Input.Ancestors) == 0 || !loom.ValidResourceID(step.Input.StopOperation, "op-")) {
		return fmt.Errorf("restore predecessor/stop proof missing")
	}
	if (step.Input.SlotBudget.Kind != "sandbox_slot" && step.Input.SlotBudget.Kind != "build_slot") || step.Input.SlotBudget.Units < 0 || step.Input.SlotBudget.Units > 1 {
		return fmt.Errorf("resource slot budget is incomplete")
	}
	if step.Input.DiskKey == "" || !loom.ValidResourceID(step.Input.SlotOperation, "op-") || step.Input.RuntimeBytes <= 0 {
		return fmt.Errorf("resource responsibility identity missing")
	}
	if step.Action == "cold_start" {
		unprepared := step.State.Phase == "admitted" || step.State.Phase == "prepare_intent"
		if unprepared != (step.State.DiskIdentity == nil) {
			return fmt.Errorf("cold disk completion proof missing or out of phase")
		}
	}
	if step.Action == "release" && step.Input.DiskIdentity == nil {
		return fmt.Errorf("release disk witness missing")
	}
	directory := filepath.Join(stateDirectory, "vms", r.VMID)
	disk := filepath.Join(directory, "disks", source+".raw")
	restoreDir := ""
	if step.Input.Restore != nil {
		if step.Action == "cold_start" {
			return fmt.Errorf("cold step contains restore source")
		}
		disk = filepath.Join(directory, "versions", source, "disk.raw")
		restoreDir = filepath.Join(directory, "versions", source, "restore")
	} else if step.Action == "clone" || step.Action == "restore" {
		return fmt.Errorf("clone source proof missing")
	}
	if r.Dir != directory || r.Disk != disk || r.RunDir != filepath.Join(directory, "runs", r.Instance) || r.RestoreDir != restoreDir || r.ImageDir != filepath.Join(stateDirectory, "images", r.Config.Image[7:]) || step.Input.Image.Digest != r.Config.Image {
		return fmt.Errorf("resource step paths or image proof mismatch")
	}
	return nil
}

type InstanceInspector interface {
	// Inspect observes the identified instance and reports uncertainty as an error.
	Inspect(ctx context.Context, resource loomtypes.Resource) (loomtypes.Observation, error)
}

func inspectStoppedGenerations(ctx context.Context, inspector InstanceInspector, generations []ResourceStep) error {
	for _, generation := range generations {
		observation, err := inspector.Inspect(ctx, generation.Input.Resource)
		if err != nil {
			return err
		}
		if observation.Alive || observation.Network {
			return fmt.Errorf("%w: known instance host removal unconfirmed", errs.ErrUnknown)
		}
	}
	return nil
}

// LoadReadyInstance verifies the provision witness and current VM ownership for data admission.
func LoadReadyInstance(ctx context.Context, db *sql.Tx, sourceOperation, instance string) (ResourceStep, error) {
	source, err := LoadResourceStepInTx(ctx, db, sourceOperation)
	if err != nil {
		return source, err
	}
	vm, current, owner, err := LoadVMInTx(ctx, db, source)
	if err != nil {
		return source, err
	}
	if instance == "" || source.Status != "succeeded" || source.State.Witness != instance || current != instance || owner != "" || !vm.Verified || !vm.AgentReady || vm.Deleting {
		return source, fmt.Errorf("%w: sandbox instance is not verified ready", errs.ErrConflict)
	}
	return source, nil
}

func loadVM(ctx context.Context, db store.TransactionalDB, step ResourceStep) (VMRecord, string, string, error) {
	current, err := LoadOwnership(ctx, db, step.Candidate)
	return verifyVM(step, current, err)
}

func LoadVMInTx(ctx context.Context, tx *sql.Tx, step ResourceStep) (VMRecord, string, string, error) {
	current, err := LoadOwnershipInTx(ctx, tx, step.Candidate)
	return verifyVM(step, current, err)
}

func verifyVM(step ResourceStep, current CurrentOwnership, err error) (VMRecord, string, string, error) {
	var record VMRecord
	if err != nil {
		return record, "", "", err
	}
	record = current.Record
	if !reflect.DeepEqual(record.Resource, step.Input.Resource) {
		return record, "", "", fmt.Errorf("VM candidate resource changed")
	}
	return record, current.Instance, current.Owner, nil
}

func ExpectedCurrentInstance(step ResourceStep, current string) bool {
	if current == step.Input.Resource.Instance {
		return true
	}
	if step.Action != "restore" || current != step.ExpectedInstance {
		return false
	}
	switch step.State.Phase {
	case "admitted", "restore_prepare_intent", "restore_candidate_prepared", "restore_candidate_copied", "restore_candidate_renamed", "restore_candidate_synced", "restore_materials_complete", "restore_resources_ready":
		return true
	default:
		return false
	}
}

func copyRestoreMaterials(proof *loom.RestoreMaterials) *loom.RestoreMaterials {
	if proof == nil {
		return nil
	}
	var copy loom.RestoreMaterials
	if err := json.Unmarshal(operation.Encode(proof), &copy); err != nil {
		panic(err)
	}
	return &copy
}
