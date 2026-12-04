package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

// Collaborator exposes the sandbox proof reads and transaction participation
// as machine's collaborator port. All funcs run inside the caller's snapshot
// or transaction without retaining a store, runtime, or application handle.
func Collaborator() machine.SandboxCollaborator {
	return machine.SandboxCollaborator{
		ReadSandbox:                LoadSandbox,
		ReadActivationProof:        readActivationProof,
		SettingsCount:              settingsCount,
		VerifyStopParent:           verifyStopParent,
		VerifyCaptureDiscardParent: verifyCaptureDiscardParent,
		VerifyCaptureDiscardLink:   verifyCaptureDiscardLink,
		CurrentSlotBudget:          currentSlotBudget,
		VerifyReleaseDestination:   validateReleaseSlotDestination,
		VerifyResumeDestination:    verifyResumeDestinationProof,
		VerifyProvisionIntent:      verifyProvisionIntent,
		PublishInstance:            publishSandboxInstance,
		FailActivation:             failActivation,
		TerminateSandbox:           terminateSandbox,
		CompleteRelease:            completeRelease,
		ReturnSleepSlot:            returnSleepSlot,
		ReinstatePausedSandbox:     reinstatePausedSandbox,
	}
}

// ResourceProof projects an already decoded frozen step without consulting
// current sandbox ownership or deriving a replacement resource witness.
func (step ActivationStep) ResourceProof() machine.ActivationProof {
	return machine.ActivationProof{
		OperationID:       step.OperationID,
		Key:               step.Key,
		Hash:              step.Hash,
		Status:            step.Status,
		Phase:             step.Phase,
		ResourceOperation: step.Input.ResourceOperation,
		ResourceHash:      step.Input.ResourceHash,
		ExpectedInstance:  step.Input.ExpectedInstance,
	}
}

func settingsCount(ctx context.Context, query store.DBTX, id string) (int64, error) {
	return dbgen.New(query).CountSandboxSettings(ctx, id)
}

func readActivationProof(ctx context.Context, query store.DBTX, id string) (machine.ActivationProof, error) {
	step, err := LoadActivation(ctx, query, id)
	if err != nil {
		return machine.ActivationProof{}, err
	}
	return step.ResourceProof(), nil
}

func verifyStopParent(ctx context.Context, query *sql.Tx, proof machine.StopParentProof) (string, error) {
	step, source, record := proof.Step, proof.Source, proof.Sandbox
	parent, err := LoadLifecycleStep(ctx, query, step.Input.Lifecycle)
	if err != nil {
		return "", err
	}
	childOp, _, err := machine.LoadChildOperationInTx(ctx, query, parent.OperationID, "stop")
	if err != nil {
		return "", err
	}
	fence, err := LifecycleFence(ctx, query, record.ID)
	if err != nil {
		return "", err
	}
	if (parent.Input.Command.Action != "rollback" && parent.Input.Command.Action != "release") || workflow.IsTerminal(parent.Status) || parent.Input.OwnerTenantID != source.Input.TenantID || parent.Input.Source.OperationID != source.OperationID || parent.Input.Source.InputHash != source.Hash || parent.Input.SourceInstance != step.Input.Request.ExpectedInstance || childOp.ID != step.OperationID || fence != parent.OperationID {
		return "", fmt.Errorf("rollback stop no longer owns original instance")
	}
	return parent.Input.Sandbox.State, nil
}

func verifyCaptureDiscardParent(ctx context.Context, query *sql.Tx, step machine.CaptureDiscardStep, record ownership.SandboxRecord) (bool, error) {
	input, request := step.Input, step.Input.Request
	source := input.Source
	resource := source.Input.Source
	parent, err := LoadLifecycleStep(ctx, query, input.Lifecycle)
	if err != nil {
		return false, err
	}
	fence, err := LifecycleFence(ctx, query, record.ID)
	if err != nil {
		return false, err
	}
	found := false
	for _, ref := range parent.Input.CaptureFailures {
		if ref.OperationID == source.OperationID && ref.InputHash == source.Hash {
			found = true
		}
	}
	stopOp, _, err := machine.LoadChildOperationInTx(ctx, query, parent.OperationID, "stop")
	if err != nil {
		return false, err
	}
	if !found || workflow.IsTerminal(parent.Status) || parent.Input.Command.Action != "release" || parent.Input.OwnerTenantID != request.TenantID || parent.Input.Sandbox.ID != request.SandboxID || parent.Input.Source.OperationID != resource.OperationID || parent.Input.SourceInstance != request.ExpectedInstance || stopOp.ID != request.StopOperationID || fence != parent.OperationID {
		return false, fmt.Errorf("capture discard release authority changed")
	}
	return record.State == parent.Input.Sandbox.State, nil
}

func verifyCaptureDiscardLink(ctx context.Context, query *sql.Tx, step machine.CaptureDiscardStep) error {
	childOp, _, err := machine.LoadChildOperationInTx(ctx, query, step.Input.Lifecycle, "failed-capture:"+step.Input.Source.OperationID)
	if err != nil {
		return err
	}
	if childOp.ID != step.OperationID {
		return fmt.Errorf("capture discard release child changed")
	}
	return nil
}

func verifyResumeDestinationProof(ctx context.Context, tx *sql.Tx, destination *machine.QuotaDestination) (machine.ResumeDestinationProof, error) {
	parent, err := verifyResumeDestination(ctx, tx, destination)
	if err != nil {
		return machine.ResumeDestinationProof{}, err
	}
	return machine.ResumeDestinationProof{
		OperationID: parent.OperationID,
		TenantID:    parent.Input.OwnerTenantID,
		SandboxID:   parent.Input.Sandbox.ID,
	}, nil
}

func terminateSandbox(ctx context.Context, tx *sql.Tx, termination machine.SandboxTermination) error {
	record := termination.Sandbox
	return store.RequireOne(dbgen.New(tx).TerminateLiveSandbox(ctx, dbgen.TerminateLiveSandboxParams{
		ID:                record.ID,
		Tenant:            termination.TenantID,
		OperationID:       optionalID(termination.OperationID),
		SourceOperationID: optionalID(record.SourceOperation),
		Instance:          record.Instance,
	}))
}

func completeRelease(ctx context.Context, tx *sql.Tx, step machine.ResourceStep) error {
	input := step.Input
	if input.SlotDestination != nil && input.SlotDestination.Kind == "sleep" {
		parent, err := LoadLifecycleStep(ctx, tx, input.SlotDestination.OperationID)
		if err != nil {
			return err
		}
		if parent.Input.Command.Action == "resume" {
			if err = reinstatePausedSandbox(ctx, tx, input.SlotDestination); err != nil {
				return err
			}
		}
	}
	if input.SlotDestination != nil && input.SlotDestination.Kind == "claim" {
		if err := retireSelectedPool(ctx, tx, step); err != nil {
			return err
		}
	}
	return nil
}

func publishSandboxInstance(ctx context.Context, tx *sql.Tx, record ownership.SandboxRecord, instance string) error {
	return store.RequireOne(dbgen.New(tx).PublishSandboxInstance(ctx, dbgen.PublishSandboxInstanceParams{
		Instance:          instance,
		SourceOperationID: optionalID(record.SourceOperation),
		VmID:              record.VMID,
		ID:                record.ID,
		Tenant:            record.TenantID,
	}))
}

func failActivation(ctx context.Context, tx *sql.Tx, id string) error {
	activation, err := LoadActivation(ctx, tx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil || workflow.IsTerminal(activation.Status) {
		return err
	}
	return transitionActivation(ctx, tx, activation, "blocked", "failed")
}
