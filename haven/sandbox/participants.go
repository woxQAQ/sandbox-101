package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

// OwnershipProofs reads canonical sandbox ownership without retaining a store,
// runtime or application. The transaction is always supplied by the workflow.
type OwnershipProofs struct{}

func (OwnershipProofs) ReadSandbox(ctx context.Context, query store.DBTX, id, tenant string) (ownership.SandboxRecord, error) {
	return LoadSandbox(ctx, query, id, tenant)
}

// SupplyCleanupProofs holds no connection or running service.
type SupplyCleanupProofs struct {
	OwnershipProofs
}

func (SupplyCleanupProofs) SettingsCount(ctx context.Context, query store.DBTX, id string) (int64, error) {
	return dbgen.New(query).CountSandboxSettings(ctx, id)
}

// StopProofs retains no running service or mutable connection.
type StopProofs struct {
	OwnershipProofs
}

func (StopProofs) VerifyStopParent(ctx context.Context, query *sql.Tx, proof machine.StopParentProof) (string, error) {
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
	if (parent.Input.Command.Action != "rollback" && parent.Input.Command.Action != "release") || operation.IsTerminal(parent.Status) || parent.Input.OwnerTenantID != source.Input.TenantID || parent.Input.Source.OperationID != source.OperationID || parent.Input.Source.InputHash != source.Hash || parent.Input.SourceInstance != step.Input.Request.ExpectedInstance || childOp.ID != step.OperationID || fence != parent.OperationID {
		return "", fmt.Errorf("rollback stop no longer owns original instance")
	}
	return parent.Input.Sandbox.State, nil
}

// CaptureDiscardProofs is a stateless reader of retained release authority.
type CaptureDiscardProofs struct {
	OwnershipProofs
}

func (CaptureDiscardProofs) VerifyCaptureDiscardParent(ctx context.Context, query *sql.Tx, step machine.CaptureDiscardStep, record ownership.SandboxRecord) (bool, error) {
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
	if !found || operation.IsTerminal(parent.Status) || parent.Input.Command.Action != "release" || parent.Input.OwnerTenantID != request.TenantID || parent.Input.Sandbox.ID != request.SandboxID || parent.Input.Source.OperationID != resource.OperationID || parent.Input.SourceInstance != request.ExpectedInstance || stopOp.ID != request.StopOperationID || fence != parent.OperationID {
		return false, fmt.Errorf("capture discard release authority changed")
	}
	return record.State == parent.Input.Sandbox.State, nil
}

// VerifyCaptureDiscardLink applies only after child admission has committed the
// original parent link. Parent authority is verified separately in the same snapshot.
func (CaptureDiscardProofs) VerifyCaptureDiscardLink(ctx context.Context, query *sql.Tx, step machine.CaptureDiscardStep) error {
	childOp, _, err := machine.LoadChildOperationInTx(ctx, query, step.Input.Lifecycle, "failed-capture:"+step.Input.Source.OperationID)
	if err != nil {
		return err
	}
	if childOp.ID != step.OperationID {
		return fmt.Errorf("capture discard release child changed")
	}
	return nil
}

// ActivationProofs is a stateless proof reader, usable with the read-only
// startup probe before application services or workers exist.
type ActivationProofs struct{}

func (ActivationProofs) ReadActivationProof(ctx context.Context, query store.DBTX, id string) (machine.ActivationProof, error) {
	step, err := LoadActivation(ctx, query, id)
	if err != nil {
		return machine.ActivationProof{}, err
	}
	return step.ResourceProof(), nil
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

// VMReclamationProofs reads the original business authority without retaining a
// connection or capturing a running application.
type VMReclamationProofs struct {
	OwnershipProofs
}

func (VMReclamationProofs) CurrentSlotBudget(ctx context.Context, query *sql.Tx, record ownership.SandboxRecord, source machine.ResourceStep) (quota.SlotBudget, error) {
	return currentSlotBudget(ctx, query, record, source)
}

func (VMReclamationProofs) VerifyReleaseDestination(ctx context.Context, tx *sql.Tx, step machine.ResourceStep) error {
	return validateReleaseSlotDestination(ctx, tx, step)
}

func (VMReclamationProofs) VerifyResumeDestination(ctx context.Context, tx *sql.Tx, destination *machine.QuotaDestination) (machine.ResumeDestinationProof, error) {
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

// VMReclamationParticipant participates in the transaction owned by physical deletion.
type VMReclamationParticipant struct{}

// Collaborator exposes the sandbox proof reads and transaction participation
// as machine's collaborator port. All funcs run inside the caller's snapshot
// or transaction.
func Collaborator() machine.SandboxCollaborator {
	ownershipProofs := OwnershipProofs{}
	reclamationProofs := VMReclamationProofs{}
	reclamationParticipant := VMReclamationParticipant{}
	provisionParticipant := ProvisionTxParticipant{}
	return machine.SandboxCollaborator{
		ReadSandbox:                ownershipProofs.ReadSandbox,
		ReadActivationProof:        ActivationProofs{}.ReadActivationProof,
		SettingsCount:              SupplyCleanupProofs{}.SettingsCount,
		VerifyStopParent:           StopProofs{}.VerifyStopParent,
		VerifyCaptureDiscardParent: CaptureDiscardProofs{}.VerifyCaptureDiscardParent,
		VerifyCaptureDiscardLink:   CaptureDiscardProofs{}.VerifyCaptureDiscardLink,
		CurrentSlotBudget:          reclamationProofs.CurrentSlotBudget,
		VerifyReleaseDestination:   reclamationProofs.VerifyReleaseDestination,
		VerifyResumeDestination:    reclamationProofs.VerifyResumeDestination,
		VerifyProvisionIntent:      ProvisionProofs{}.VerifyProvisionIntent,
		PublishInstance:            provisionParticipant.PublishInstance,
		FailActivation:             provisionParticipant.FailActivation,
		TerminateSandbox:           reclamationParticipant.TerminateSandbox,
		CompleteRelease:            reclamationParticipant.CompleteRelease,
		ReturnSleepSlot:            reclamationParticipant.ReturnSleepSlot,
		ReinstatePausedSandbox:     reclamationParticipant.ReinstatePausedSandbox,
	}
}

func (VMReclamationParticipant) ReturnSleepSlot(ctx context.Context, tx *sql.Tx, destination *machine.QuotaDestination) error {
	return returnSleepSlot(ctx, tx, destination)
}

func (VMReclamationParticipant) ReinstatePausedSandbox(ctx context.Context, tx *sql.Tx, destination *machine.QuotaDestination) error {
	return reinstatePausedSandbox(ctx, tx, destination)
}

func (VMReclamationParticipant) TerminateSandbox(ctx context.Context, tx *sql.Tx, termination machine.SandboxTermination) error {
	record := termination.Sandbox
	return store.RequireOne(dbgen.New(tx).TerminateLiveSandbox(ctx, dbgen.TerminateLiveSandboxParams{
		ID:                record.ID,
		Tenant:            termination.TenantID,
		OperationID:       optionalID(termination.OperationID),
		SourceOperationID: optionalID(record.SourceOperation),
		Instance:          record.Instance,
	}))
}

func (VMReclamationParticipant) CompleteRelease(ctx context.Context, tx *sql.Tx, step machine.ResourceStep) error {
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

// ProvisionProofs retains no connection or running service.
type ProvisionProofs struct{}

func (ProvisionProofs) VerifyProvisionIntent(proofs machine.ResourceProofs, ctx context.Context, tx *sql.Tx, step machine.ResourceStep) (machine.VMRecord, ownership.SandboxRecord, operation.Result, error) {
	return verifyProvisionIntent(proofs, ctx, tx, step)
}

// ProvisionTxParticipant writes only through the transaction owned by the resource
// workflow; activation delivery remains under the coordinator's VM guard.
type ProvisionTxParticipant struct{}

func (ProvisionTxParticipant) PublishInstance(ctx context.Context, tx *sql.Tx, record ownership.SandboxRecord, instance string) error {
	return store.RequireOne(dbgen.New(tx).PublishSandboxInstance(ctx, dbgen.PublishSandboxInstanceParams{
		Instance:          instance,
		SourceOperationID: optionalID(record.SourceOperation),
		VmID:              record.VMID,
		ID:                record.ID,
		Tenant:            record.TenantID,
	}))
}

func (ProvisionTxParticipant) FailActivation(ctx context.Context, tx *sql.Tx, id string) error {
	activation, err := LoadActivation(ctx, tx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil || operation.IsTerminal(activation.Status) {
		return err
	}
	return transitionActivation(ctx, tx, activation, "blocked", "failed")
}
