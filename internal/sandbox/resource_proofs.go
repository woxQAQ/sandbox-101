package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/tenant"
)

// ResourceProofs verifies retained VM generations together with their sandbox
// disk custody and activation-bound network policy retirement.
type ResourceProofs struct {
	snapshots machine.SnapshotProofs
}

func newResourceProofs(snapshots machine.SnapshotProofs) ResourceProofs {
	return ResourceProofs{
		snapshots: snapshots,
	}
}

// Snapshots returns the underlying machine-level snapshot history verifier.
func (proofs ResourceProofs) Snapshots() machine.SnapshotProofs {
	return proofs.snapshots
}

func (proofs ResourceProofs) GenerationHistory(ctx context.Context, tx *sql.Tx, step machine.ResourceStep) ([]machine.ResourceStep, error) {
	return proofs.GenerationHistoryAt(ctx, tx, step, machine.CostHolder{
		Kind: "active_use",
		ID:   "sandbox:" + step.Input.SandboxID,
	})
}

func (proofs ResourceProofs) GenerationHistoryAt(ctx context.Context, tx *sql.Tx, step machine.ResourceStep, holder machine.CostHolder) ([]machine.ResourceStep, error) {
	seen := map[string]bool{
		step.OperationID: true,
	}
	var history []machine.ResourceStep
	for index, reference := range step.Input.Ancestors {
		if seen[reference.OperationID] {
			return nil, fmt.Errorf("cyclic or duplicate generation history")
		}
		seen[reference.OperationID] = true
		prior, err := machine.LoadResourceStep(ctx, tx, reference.OperationID)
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

func (proofs ResourceProofs) VerifyGeneration(ctx context.Context, tx *sql.Tx, source machine.ResourceStep) error {
	return proofs.VerifyGenerationAt(ctx, tx, source, machine.CostHolder{
		Kind: "active_use",
		ID:   "sandbox:" + source.Input.SandboxID,
	})
}

func (proofs ResourceProofs) VerifyGenerationAt(ctx context.Context, tx *sql.Tx, source machine.ResourceStep, holder machine.CostHolder) error {
	if err := machine.VerifyGenerationBase(ctx, tx, proofs.snapshots, source); err != nil {
		return err
	}
	disk := tenant.CostIdentity{
		TenantID:        source.Input.TenantID,
		Kind:            "vm_disk",
		Key:             source.Input.DiskKey,
		SourceOperation: source.OperationID,
	}
	count, err := CountCostHolder(ctx, tx, disk, holder)
	if err != nil || count != 1 {
		return fmt.Errorf("retained generation disk custody changed: %v", err)
	}
	return nil
}

func (proofs ResourceProofs) CleanupGenerations(ctx context.Context, tx *sql.Tx, source machine.ResourceStep, holder machine.CostHolder) ([]machine.ResourceStep, error) {
	history, err := proofs.GenerationHistoryAt(ctx, tx, source, holder)
	if err != nil {
		return nil, err
	}
	return append(history, source), nil
}

// RetireVMPolicy retires all direct-policy retirement steps and clears the
// persisted network-policy row after verifying the activation's original linkage.
func (proofs ResourceProofs) RetireVMPolicy(ctx context.Context, tx *sql.Tx, generations []machine.ResourceStep, retirement string) error {
	if len(generations) == 0 {
		return fmt.Errorf("policy retirement lacks resource generations")
	}
	if err := machine.RetireDirectGenerations(ctx, tx, generations, retirement); err != nil {
		return err
	}
	vmID := generations[0].Candidate
	witness, err := machine.LoadPolicyWitness(ctx, tx, vmID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	instance, operationID := witness.Instance, witness.OperationID
	activation, err := LoadActivation(ctx, tx, operationID)
	if err != nil {
		return err
	}
	known := false
	for _, generation := range generations {
		if generation.Candidate == vmID && generation.Input.Resource.Instance == instance &&
			activation.Input.ExpectedInstance == instance &&
			activation.Input.ResourceOperation == generation.OperationID &&
			activation.Input.ResourceHash == generation.Hash {
			known = true
		}
	}
	if !known {
		return fmt.Errorf("%w: network policy retirement lacks exact historical instance", errs.ErrManualRecovery)
	}
	return machine.DeleteNetworkPolicy(ctx, tx, vmID, instance, operationID)
}
