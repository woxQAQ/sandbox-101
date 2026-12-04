package sandbox

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
)

// ForkBatch contains every original placement, in request order. It is built
// from one database snapshot, after validating every branch dependency.
type ForkBatch struct {
	Branches []ForkBranch
}

// ForkBranch binds a parent role to its admitted clone and immutable VM birth.
// Mutable execution progress is read separately when retiring a branch.
type ForkBranch struct {
	Index        int
	Role         string
	Target       ownership.SandboxRecord
	Request      machine.CloneRequest
	Child        machine.ChildOperation
	ResourceHash string
	Instance     string
}

func (batch *ForkBatch) count() int {
	if batch == nil {
		return 0
	}
	return len(batch.Branches)
}

func (batch *ForkBatch) operationIDs() []string {
	if batch == nil {
		return nil
	}
	ids := make([]string, len(batch.Branches))
	for i, branch := range batch.Branches {
		ids[i] = branch.Child.ID
	}
	return ids
}

func (step ForkStep) verifyAdmission(parent operation.ProjectionSource) error {
	request := parent.Request
	request.Submitted = nil // The step freezes the admitted command after normalization.
	if !request.Equal(operation.CommandRequest(step.Input.Command)) || parent.CallerRole != step.Input.CallerRole || parent.ScopeKind != operation.ScopeTenant || parent.ScopeID != step.Input.RequestTenantID {
		return fmt.Errorf("%w: fork group differs from its original admission", errs.ErrManualRecovery)
	}
	if !sameForkTargets(parent.Result.SandboxIDs, forkTargetIDs(step.Input)) || parent.Result.SandboxID != step.Input.Targets[0].ID {
		return fmt.Errorf("%w: fork targets differ from the original operation", errs.ErrManualRecovery)
	}
	if step.Status != parent.Status && (operation.IsTerminal(step.Status) || operation.IsTerminal(parent.Status)) {
		return fmt.Errorf("%w: fork operation and step disagree on completion", errs.ErrManualRecovery)
	}
	return nil
}

func (step ForkStep) validateProgress(count int) error {
	phase := step.State.Phase
	full := count == len(step.Input.Targets)
	var valid bool
	switch phase {
	case "admitted":
		valid = step.Status == "pending" && count == 0 && step.Input.Source != nil
	case "captured":
		// Snapshot forks start captured. Running sources reach it by handoff.
		status := "running"
		if step.Input.Snapshot != nil {
			status = "pending"
		}
		valid = step.Status == status && count == 0
	case "allocated":
		valid = step.Status == "running" && full
	case "compensating":
		valid = step.Status == "running" && (full || count == 0)
	case "complete":
		valid = step.Status == "succeeded" && full
	case "failed":
		valid = step.Status == "failed" && (full || count == 0)
	}
	failure := phase == "compensating" || phase == "failed"
	if !valid || failure != (step.State.Error != "") {
		return fmt.Errorf("%w: inconsistent fork %s/%s with %d branches", errs.ErrManualRecovery, phase, step.Status, count)
	}
	return nil
}

func (step ForkStep) branchIntent(index int) (machine.CloneRequest, operation.Request) {
	request := machine.CloneRequest{
		TenantID:   step.Input.OwnerTenantID,
		Key:        fmt.Sprintf("%s:branch:%d", step.OperationID, index),
		SnapshotID: step.State.Snapshot.Snapshot.ID,
	}
	command := step.Input.Command
	command.Action, command.SandboxID, command.CheckpointID, command.Count = "fork_branch", step.Input.Targets[index].ID, "", 0
	return request, machine.NewProvisionOperationRequest(request, &command)
}

func loadForkBatch(ctx context.Context, tx *sql.Tx, step ForkStep) (*ForkBatch, error) {
	if step.State.Snapshot == nil {
		return nil, fmt.Errorf("%w: allocated fork lacks its snapshot", errs.ErrManualRecovery)
	}
	batch := &ForkBatch{
		Branches: make([]ForkBranch, 0, len(step.Input.Targets)),
	}
	candidates := make(map[string]bool, len(step.Input.Targets))
	failed := false
	for index := range step.Input.Targets {
		branch, status, err := loadForkBranch(ctx, tx, step, index)
		if err != nil {
			return nil, err
		}
		if candidates[branch.Child.Candidate] {
			return nil, fmt.Errorf("%w: duplicate fork VM candidate", errs.ErrManualRecovery)
		}
		candidates[branch.Child.Candidate] = true
		failed = failed || status == "failed"
		batch.Branches = append(batch.Branches, branch)
	}
	compensated := step.State.Phase == "compensating" || step.State.Phase == "failed"
	if step.State.Phase != "allocated" && failed != compensated {
		return nil, fmt.Errorf("%w: fork decision differs from original branch outcomes", errs.ErrManualRecovery)
	}
	return batch, nil
}

func loadForkBranch(ctx context.Context, tx *sql.Tx, step ForkStep, index int) (ForkBranch, string, error) {
	branch := ForkBranch{
		Index:  index,
		Role:   fmt.Sprintf("branch:%d", index),
		Target: step.Input.Targets[index],
	}
	child, linkStatus, err := machine.LoadChildOperationInTx(ctx, tx, step.OperationID, branch.Role)
	if err != nil {
		return branch, "", forkDependencyError(branch.Role, err)
	}
	request, intent := step.branchIntent(index)
	accepted, err := operation.NewInTx(tx).LoadProjectionSource(ctx, child.ID)
	if err != nil {
		return branch, "", forkDependencyError(branch.Role, err)
	}
	if child.Kind != "clone" || !accepted.Request.Equal(intent) || accepted.Key != request.Key || accepted.ScopeKind != operation.ScopeTenant || accepted.ScopeID != request.TenantID || accepted.CallerRole != step.Input.CallerRole {
		return branch, "", fmt.Errorf("%w: fork %s differs from its admitted clone request", errs.ErrManualRecovery, branch.Role)
	}
	resource, err := machine.LoadResourceStepInTx(ctx, tx, child.ID)
	if err != nil {
		return branch, "", forkDependencyError(branch.Role, err)
	}
	input := resource.Input
	if resource.Action != "clone" || resource.Candidate != child.Candidate || child.Candidate == "" || accepted.Result.VMID != child.Candidate || accepted.Result.SandboxID != branch.Target.ID {
		return branch, "", fmt.Errorf("%w: fork %s clone candidate changed", errs.ErrManualRecovery, branch.Role)
	}
	if input.SlotOperation != step.OperationID || input.SandboxID != branch.Target.ID || input.TenantID != branch.Target.TenantID || !input.Resource.Config.Equal(step.Input.Spec.Config()) || !reflect.DeepEqual(input.Restore, step.State.Snapshot) {
		return branch, "", fmt.Errorf("%w: fork %s clone source or placement changed", errs.ErrManualRecovery, branch.Role)
	}
	activation, err := LoadActivation(ctx, tx, child.ID)
	if err != nil {
		return branch, "", forkDependencyError(branch.Role, err)
	}
	settings := step.Input.Settings
	settings.Generation = child.ID
	expected := ActivationInput{
		RequestTenantID:   request.TenantID,
		TenantID:          request.TenantID,
		SandboxID:         branch.Target.ID,
		ResourceOperation: child.ID,
		ResourceHash:      resource.Hash,
		ExpectedInstance:  input.Resource.Instance,
		Settings:          settings,
		ResetIdentity:     true,
	}
	if activation.Key != ActivationKey("") || !reflect.DeepEqual(activation.Input, expected) {
		return branch, "", fmt.Errorf("%w: fork %s activation differs from its original resource", errs.ErrManualRecovery, branch.Role)
	}
	if err := verifyForkBranchOutcome(resource, activation, accepted.Status); err != nil {
		return branch, "", err
	}
	// Until delivery, the original placement is still fenced for this clone.
	// Completed branches can already have been renewed, paused or released.
	if !operation.IsTerminal(accepted.Status) {
		placement, err := LoadSandbox(ctx, tx, branch.Target.ID, branch.Target.TenantID)
		if err != nil {
			return branch, "", forkDependencyError(branch.Role, err)
		}
		if placement.Birth != branch.Target.Birth || placement.VMID != child.Candidate || placement.SourceOperation != child.ID || placement.OperationID != child.ID {
			return branch, "", fmt.Errorf("%w: fork %s lost its original placement", errs.ErrManualRecovery, branch.Role)
		}
	}
	// The resource link can still be pending after the child commits. Its
	// terminal status records resource completion, including when activation failed.
	if linkStatus != "pending" && (linkStatus != resource.Status || !operation.IsTerminal(linkStatus) || !operation.IsTerminal(accepted.Status)) {
		return branch, "", fmt.Errorf("%w: fork %s resource link outcome changed", errs.ErrManualRecovery, branch.Role)
	}
	if step.State.Phase != "allocated" && (!operation.IsTerminal(linkStatus) || !operation.IsTerminal(accepted.Status)) {
		return branch, "", fmt.Errorf("%w: fork decision lacks %s completion", errs.ErrManualRecovery, branch.Role)
	}
	branch.Child, branch.Request = child, request
	branch.Instance, branch.ResourceHash = input.Resource.Instance, resource.Hash
	return branch, accepted.Status, nil
}

func verifyForkBranchOutcome(resource machine.ResourceStep, activation ActivationStep, status string) error {
	if resource.Status == "succeeded" && (resource.State.Phase != "complete" || resource.State.Witness != resource.Input.Resource.Instance) {
		return fmt.Errorf("%w: fork clone lacks its successful generation witness", errs.ErrManualRecovery)
	}
	if status == "succeeded" && resource.Status != "succeeded" || resource.Status == "failed" && status != "failed" {
		return fmt.Errorf("%w: fork operation disagrees with its clone outcome", errs.ErrManualRecovery)
	}
	// Activation and its public outcome finish in one transaction. The clone
	// may already have succeeded when an interrupted activation is still pending.
	if operation.IsTerminal(status) || operation.IsTerminal(activation.Status) {
		if !operation.IsTerminal(resource.Status) || status != activation.Status {
			return fmt.Errorf("%w: fork operation disagrees with its activation", errs.ErrManualRecovery)
		}
	}
	return nil
}
