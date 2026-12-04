package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/supply"
)

// Only a capacity refusal from branch admission authorizes retiring this batch.
var errForkAllocationRefused = errors.New("fork branch admission refused")

// Compensation requires every cause in the error tree to confirm the same refusal.
func forkRefusal(err, cause error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		for _, child := range children {
			if !forkRefusal(child, cause) {
				return false
			}
		}
		return len(children) > 0
	}
	if child := errors.Unwrap(err); child != nil {
		return forkRefusal(child, cause)
	}
	return err != nil && errors.Is(err, cause)
}

func (f *Forks) runForkGroup(step ForkStep) error {
	for {
		switch step.State.Phase {
		case "admitted":
			childOp, err := f.childOperations.Run(step.OperationID, "capture", f.resumeChild)
			if err != nil {
				if !forkRefusal(err, errs.ErrConflict) || f.ctx.Err() != nil {
					return err
				}
				child, lookup := f.operationMonitor.GetForTenant(f.ctx, step.Input.OwnerTenantID, childOp.ID)
				if lookup != nil {
					return lookup
				}
				if child.Status != "failed" {
					return err
				}
				if err = f.compensateFork(&step, "fork source capture failed"); err != nil {
					return err
				}
				continue
			}
			if err = f.captureForkSource(&step, childOp); err != nil {
				return err
			}
		case "captured":
			if err := f.allocateFork(&step); err != nil {
				if !errors.Is(err, errForkAllocationRefused) || f.ctx.Err() != nil {
					return err
				}
				if err = f.compensateFork(&step, "fork batch allocation could not be admitted"); err != nil {
					return err
				}
				continue
			}
			if err := f.fault("fork_allocated"); err != nil {
				return err
			}
		case "allocated":
			batch := step.State.Batch
			failed, err := f.runAllocatedFork(step.OperationID, batch)
			if err != nil {
				return err
			}
			if failed {
				if err := f.compensateFork(&step, "fork branch activation failed"); err != nil {
					return err
				}
				continue
			}
			return f.completeFork(step, batch)
		case "compensating":
			batch := step.State.Batch
			if batch == nil {
				return f.compensateUnallocatedFork(step)
			}
			if err := f.retireForkBranches(step, batch); err != nil {
				return err
			}
			return f.completeFork(step, batch)
		case "complete", "failed":
			return nil
		default:
			return fmt.Errorf("%w: fork group phase is unknown", errs.ErrManualRecovery)
		}
	}
}

func (f *Forks) runAllocatedFork(parent string, batch *ForkBatch) (bool, error) {
	f.registry.CopyOperationSecrets(parent, batch.operationIDs()...)
	for _, branch := range batch.Branches {
		// A worker owned by direct retirement can finish with the branch still pending.
		if !f.dispatchBranch(branch) {
			return false, errs.ErrInterrupted
		}
	}
	failed := false
	for _, branch := range batch.Branches {
		child, err := f.operationMonitor.WaitAccepted(f.ctx, branch.Request.TenantID, branch.Child.ID)
		if err != nil && !child.IsTerminalFailure(err) {
			return false, err
		}
		if err := f.childOperations.Complete(parent, branch.Role, branch.Child); err != nil {
			return false, err
		}
		failed = failed || child.Status == "failed"
	}
	return failed, nil
}

func (f *Forks) captureForkSource(step *ForkStep, childOp machine.ChildOperation) error {
	capture, err := machine.LoadCapture(f.ctx, f.store.Database, childOp.ID)
	if err != nil {
		return forkDependencyError("capture step", err)
	}
	if capture.Status != "succeeded" || capture.State.Phase != "complete" || childOp.Candidate != capture.Input.Snapshot.ID || step.Input.Source == nil || !reflect.DeepEqual(capture.Input.Source, *step.Input.Source) {
		return fmt.Errorf("%w: fork capture lacks its original completed source", errs.ErrManualRecovery)
	}
	source, err := capture.Publication(step.Input.OwnerTenantID)
	if err != nil {
		return err
	}
	if err = f.proofs.ValidateRestoreSource(source, step.Input.OwnerTenantID, capture); err != nil {
		return err
	}
	if err = machine.VerifyRestoreSourceFiles(source); err != nil {
		return err
	}
	f.storeWriteMu.Lock()
	defer f.storeWriteMu.Unlock()
	tx, err := f.store.Database.BeginTx(f.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadForkInTx(f.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if current.Hash != step.Hash || !reflect.DeepEqual(current.State, step.State) {
		return fmt.Errorf("%w: fork capture handoff changed", errs.ErrConflict)
	}
	currentSource, err := f.proofs.LoadSnapshotSourceForRestoreInTx(f.ctx, tx, step.Input.OwnerTenantID, source.Snapshot.ID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(currentSource, source) {
		return fmt.Errorf("%w: fork capture source changed before pinning", errs.ErrConflict)
	}
	if err = machine.PinSnapshotSource(f.ctx, tx, machine.SourceLease{
		SnapshotID:  source.Snapshot.ID,
		OperationID: step.OperationID,
		StepKey:     "fork_group",
	}); err != nil {
		return err
	}
	state := step.State
	state.Phase = "captured"
	state.Snapshot = &source
	if err = transitionFork(f.ctx, tx, *step, state, "running"); err != nil {
		return err
	}
	if err = f.fault("fork_capture_before_commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	step.State, step.Status = state, "running"
	return nil
}

func (f *Forks) allocateFork(step *ForkStep) error {
	if step.State.Snapshot == nil {
		return fmt.Errorf("%w: fork allocation lacks frozen source", errs.ErrManualRecovery)
	}
	source := *step.State.Snapshot
	if err := machine.VerifyRestoreSourceFiles(source); err != nil {
		return err
	}
	manifest, err := image.LoadManifest(f.ctx, f.store.Database, step.Input.Spec.Image)
	if err != nil {
		return err
	}
	if err = image.VerifyFiles(manifest, filepath.Join(f.store.Directory, "images", manifest.Digest[7:])); err != nil {
		return err
	}
	f.storeWriteMu.Lock()
	defer f.storeWriteMu.Unlock()
	if err = f.admissionGate.Check(); err != nil {
		return err
	}
	tx, err := f.store.Database.BeginTx(f.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadForkInTx(f.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if current.Hash != step.Hash || !reflect.DeepEqual(current.State, step.State) || current.State.Phase != "captured" {
		return fmt.Errorf("%w: fork allocation intent changed", errs.ErrConflict)
	}
	restore := leasedSnapshot(source, current.OperationID, "fork_group")
	if err = restore.verify(f.ctx, tx, f.proofs, current.Input.OwnerTenantID); err != nil {
		return err
	}
	budget := forkFunding(current.Input)
	if err = consumeForkForecast(f.ctx, tx, current, budget); err != nil {
		return err
	}
	for index, target := range current.Input.Targets {
		parent := &forkBranchAdmission{
			Group:  current,
			Target: target,
			Index:  index,
		}
		request, operationRequest := current.branchIntent(index)
		admission := ProvisionAdmission{
			Request: supply.ProvisionRequest{
				TenantID:         request.TenantID,
				Key:              request.Key,
				OperationRequest: operationRequest,
				Spec:             forkBranchSpec(step.Input.Spec, source),
				Image:            manifest,
			},
			Restore:    restore,
			CallerRole: step.Input.CallerRole,
			Target: &ProvisionTarget{
				Sandbox:       target,
				SlotOperation: step.OperationID,
				SlotHolder:    forkSlotHolder(step.OperationID, target.ID),
				Parent:        parent,
				Activation:    &step.Input.Settings,
			},
		}
		if err := verifyProvisionMaterials(f.ctx, tx, admission); err != nil {
			return err
		}
		_, err := f.provisioning.admitInTx(f.ctx, tx, admission, budget.Branch)
		if err != nil {
			if forkRefusal(err, errs.ErrExhausted) {
				if rollbackErr := tx.Rollback(); rollbackErr != nil {
					return errors.Join(err, rollbackErr)
				}
				return fmt.Errorf("%w: %w", errForkAllocationRefused, err)
			}
			return err
		}
	}
	state := current.State
	state.Phase = "allocated"
	if err = writeForkTransition(f.ctx, tx, current, state, "running", len(current.Input.Targets)); err != nil {
		return err
	}
	allocated, err := LoadForkInTx(f.ctx, tx, current.OperationID)
	if err != nil {
		return err
	}
	if err = f.fault("fork_allocation_before_commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	*step = allocated
	return nil
}

func (f *Forks) compensateFork(step *ForkStep, message string) error {
	state := step.State
	state.Phase = "compensating"
	if state.Error == "" {
		state.Error = message
	}
	return f.saveFork(step, state)
}

func (f *Forks) compensateUnallocatedFork(step ForkStep) error {
	return f.finishFork(step, func(tx *sql.Tx) error {
		return retireUnallocatedFork(f.ctx, tx, step)
	})
}

func (f *Forks) completeFork(step ForkStep, batch *ForkBatch) error {
	if batch == nil || !reflect.DeepEqual(step.State.Batch, batch) || len(batch.Branches) != len(step.Input.Targets) {
		return fmt.Errorf("%w: fork completion requires the allocated batch", errs.ErrManualRecovery)
	}
	return f.finishFork(step, func(tx *sql.Tx) error {
		for _, branch := range batch.Branches {
			switch step.State.Phase {
			case "allocated":
				if err := verifyForkDelivery(f.ctx, tx, branch); err != nil {
					return err
				}
			case "compensating":
				cleanup := forkCleanupAdmission{Group: step, Branch: branch}
				if err := cleanup.completeRetirement(f.ctx, tx); err != nil {
					return err
				}
			default:
				return fmt.Errorf("%w: fork cannot complete this phase", errs.ErrConflict)
			}
		}
		return nil
	})
}

func verifyForkDelivery(ctx context.Context, tx *sql.Tx, branch ForkBranch) error {
	child, err := operation.NewInTx(tx).GetScopedState(ctx, "tenant", branch.Target.TenantID, branch.Child.ID)
	if err != nil {
		return err
	}
	view, err := operation.LoadTerminalViewInTx(ctx, tx, child.ID)
	if err != nil {
		return err
	}
	sandbox := view.Result.Sandbox
	if child.Status != "succeeded" || !child.Result.ResourceReady || child.Result.SandboxID != branch.Target.ID || child.Result.VMID != branch.Child.Candidate || view.Status != "succeeded" || sandbox == nil || sandbox.ID != branch.Target.ID || sandbox.TenantID != branch.Target.TenantID || sandbox.Epoch != branch.Target.Birth.Epoch || sandbox.VMID != branch.Child.Candidate || branch.Instance == "" || sandbox.Instance != branch.Instance {
		return fmt.Errorf("%w: fork branch lacks its original successful activation", errs.ErrManualRecovery)
	}
	return nil
}

// finishFork commits the custody handoff, source lease release and publication together.
func (f *Forks) finishFork(step ForkStep, handoff func(*sql.Tx) error) error {
	f.storeWriteMu.Lock()
	defer f.storeWriteMu.Unlock()
	tx, err := f.store.Database.BeginTx(f.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadForkInTx(f.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if current.Hash != step.Hash || !reflect.DeepEqual(current.State, step.State) {
		return fmt.Errorf("%w: fork completion changed", errs.ErrConflict)
	}
	if err = handoff(tx); err != nil {
		return err
	}
	if step.State.Snapshot != nil {
		if err = machine.ReleaseSnapshotSource(f.ctx, tx, machine.SourceLease{
			SnapshotID:  step.State.Snapshot.Snapshot.ID,
			OperationID: step.OperationID,
			StepKey:     "fork_group",
		}); err != nil {
			return err
		}
	}
	accepted, err := operation.NewInTx(tx).GetScopedState(f.ctx, "tenant", step.Input.RequestTenantID, step.OperationID)
	if err != nil {
		return err
	}
	if !sameForkTargets(accepted.Result.SandboxIDs, forkTargetIDs(step.Input)) {
		return fmt.Errorf("%w: fork result destinations changed", errs.ErrManualRecovery)
	}
	result := accepted.Result
	result.Error = step.State.Error
	state := step.State
	var status string
	var transition operation.Transition
	if step.State.Phase == "compensating" {
		status = "failed"
		state.Phase = "failed"
		result.ResourceReady = false
		transition = operation.Fail(step.OperationID, result)
	} else {
		status = "succeeded"
		state.Phase = "complete"
		result.ResourceReady = true
		transition = operation.SucceedWithResult(step.OperationID, result)
	}
	if err = transitionFork(f.ctx, tx, step, state, status); err != nil {
		return err
	}
	if err = f.finalizer.Apply(f.ctx, tx, transition); err != nil {
		return err
	}
	if err = f.fault("fork_completion_before_commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	f.registry.DropOperationSecrets(append([]string{step.OperationID}, step.State.Batch.operationIDs()...)...)
	return nil
}

type forkCleanupAdmission struct {
	Group  ForkStep
	Branch ForkBranch
}

func (a forkCleanupAdmission) role() string {
	return fmt.Sprintf("retire:%d", a.Branch.Index)
}

func (a forkCleanupAdmission) discardRequest() machine.DiscardRequest {
	return machine.DiscardRequest{
		TenantID:          a.Branch.Target.TenantID,
		Key:               a.Group.OperationID + ":discard:" + a.Branch.Target.ID,
		SandboxID:         a.Branch.Target.ID,
		FailedOperationID: a.Branch.Child.ID,
		ExpectedInstance:  a.Branch.Instance,
	}
}

func (a forkCleanupAdmission) releaseRequest() LifecycleRequest {
	return LifecycleRequest{
		Principal: authorization.Principal{Root: true, TenantID: a.Branch.Target.TenantID},
		Key:       a.Group.OperationID + ":release:" + a.Branch.Target.ID,
		Command:   operation.Intent{Action: "release", SandboxID: a.Branch.Target.ID},
	}
}

// retirementSource chooses the cleanup from the clone outcome. A failed activation
// can still own a successfully created generation with a release witness.
func (a forkCleanupAdmission) retirementSource(ctx context.Context, tx *sql.Tx) (machine.ResourceStep, error) {
	branch := a.Branch
	source, err := machine.LoadResourceStepInTx(ctx, tx, branch.Child.ID)
	if err != nil {
		return source, forkDependencyError(branch.Role, err)
	}
	if source.Hash != branch.ResourceHash || source.Candidate != branch.Child.Candidate || source.Input.Resource.Instance != branch.Instance || branch.Instance == "" || source.Input.SandboxID != branch.Target.ID || source.Input.TenantID != branch.Target.TenantID {
		return source, fmt.Errorf("%w: fork retirement source changed", errs.ErrManualRecovery)
	}
	if source.Status == "failed" && source.State.Witness == "" || source.Status == "succeeded" && source.State.Witness == branch.Instance && source.State.Phase == "complete" {
		return source, nil
	}
	return source, fmt.Errorf("%w: fork retirement lacks its terminal clone proof", errs.ErrManualRecovery)
}

func (a forkCleanupAdmission) verifyLiveTarget(ctx context.Context, tx *sql.Tx, source machine.ResourceStep) error {
	branch := a.Branch
	current, err := LoadSandbox(ctx, tx, branch.Target.ID, branch.Target.TenantID)
	if err != nil {
		return forkDependencyError(branch.Role, err)
	}
	if current.Birth != branch.Target.Birth || current.SourceOperation != branch.Child.ID || current.VMID != branch.Child.Candidate || current.Instance != source.State.Witness {
		return fmt.Errorf("%w: fork retirement lost its original sandbox or generation", errs.ErrManualRecovery)
	}
	if current.State == "provisioning" && current.OperationID == branch.Child.ID || current.State == "running" && current.OperationID == "" && source.Status == "succeeded" {
		return nil
	}
	return fmt.Errorf("%w: fork retirement lost ownership of its live target", errs.ErrManualRecovery)
}

func (a forkCleanupAdmission) verifyRequest(source machine.ResourceStep, request machine.ResourceAdmission) error {
	branch, child := a.Branch, request.Child
	if child.Result.SandboxID != branch.Target.ID || child.Result.VMID != branch.Child.Candidate {
		return fmt.Errorf("%w: fork retirement result targets another branch", errs.ErrManualRecovery)
	}
	if source.Status == "failed" {
		discard := a.discardRequest()
		want := operation.Request{Action: "discard", Resource: &operation.ResourceRequest{
			TenantID: discard.TenantID, Key: discard.Key, SandboxID: discard.SandboxID,
			ExpectedInstance: discard.ExpectedInstance, SourceOperationID: discard.FailedOperationID,
		}}
		if request.Kind == "discard" && request.Candidate == branch.Child.Candidate && child.Key == discard.Key && request.Request.Equal(want) {
			return nil
		}
	} else {
		release := a.releaseRequest()
		if request.Kind == "lifecycle" && request.Candidate == branch.Target.ID && child.Key == release.Key && request.Request.Equal(operation.CommandRequest(release.Command)) {
			return nil
		}
	}
	return fmt.Errorf("%w: fork retirement request differs from the original branch", errs.ErrManualRecovery)
}

// AdmitResource binds the cleanup to the original clone before the reclaimer takes ownership.
func (a *forkCleanupAdmission) AdmitResource(ctx context.Context, tx *sql.Tx, request machine.ResourceAdmission) error {
	group, err := LoadForkInTx(ctx, tx, a.Group.OperationID)
	if err != nil {
		return err
	}
	if group.Hash != a.Group.Hash || group.State.Phase != "compensating" || a.Branch.Index < 0 || a.Branch.Index >= group.State.Batch.count() || !reflect.DeepEqual(group.State.Batch.Branches[a.Branch.Index], a.Branch) {
		return fmt.Errorf("%w: fork cleanup no longer owns its branch", errs.ErrManualRecovery)
	}
	source, err := a.retirementSource(ctx, tx)
	if err != nil {
		return err
	}
	if err = a.verifyRequest(source, request); err != nil {
		return err
	}
	if err = a.verifyLiveTarget(ctx, tx, source); err != nil {
		return err
	}
	// Lifecycle writes its frozen release before invoking the parent participant.
	// Discard invokes us earlier, with its frozen failed operation in the request.
	if request.Kind == "lifecycle" {
		if _, err = a.loadRelease(ctx, tx, request.Child.ID); err != nil {
			return err
		}
	}
	return machine.RegisterChildOperation(ctx, tx, machine.ChildOperationParent{
		OperationID: group.OperationID,
		Role:        a.role(),
	}, request)
}

func (f *Forks) retireForkBranches(step ForkStep, batch *ForkBatch) error {
	if step.State.Phase != "compensating" || batch == nil || !reflect.DeepEqual(batch, step.State.Batch) || len(batch.Branches) != len(step.Input.Targets) {
		return fmt.Errorf("%w: fork retirement requires the allocated compensating batch", errs.ErrManualRecovery)
	}
	for _, branch := range batch.Branches {
		cleanup := forkCleanupAdmission{Group: step, Branch: branch}
		child, source, err := f.inspectForkRetirement(cleanup)
		if err != nil {
			return err
		}
		if child.ID == "" {
			if source.Status == "failed" {
				_, err = f.vmReclamation.AdmitDiscardForParent(f.ctx, cleanup.discardRequest(), &cleanup)
			} else {
				_, err = f.lifecycle.AdmitForParent(f.ctx, cleanup.releaseRequest(), &cleanup)
			}
			if err != nil {
				return err
			}
			child, _, err = f.inspectForkRetirement(cleanup)
			if err != nil {
				return err
			}
		}
		_, err = f.childOperations.Run(step.OperationID, cleanup.role(), func(link machine.ChildOperation) error {
			if link != child {
				return fmt.Errorf("%w: fork retirement link changed before dispatch", errs.ErrManualRecovery)
			}
			return f.resumeChild(child)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// A missing link permits admission only while the original placement is still live
// and the deterministic cleanup key has never been used.
func (f *Forks) inspectForkRetirement(a forkCleanupAdmission) (machine.ChildOperation, machine.ResourceStep, error) {
	var child machine.ChildOperation
	var source machine.ResourceStep
	tx, err := f.store.Database.BeginTx(f.ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return child, source, err
	}
	defer func() { _ = tx.Rollback() }()
	source, err = a.retirementSource(f.ctx, tx)
	if err != nil {
		return child, source, err
	}
	child, status, err := machine.LoadChildOperationInTx(f.ctx, tx, a.Group.OperationID, a.role())
	if err == nil {
		return child, source, a.verifyRetirement(f.ctx, tx, source, child, status)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return child, source, err
	}
	key := a.releaseRequest().Key
	if source.Status == "failed" {
		key = a.discardRequest().Key
	}
	_, err = operation.NewInTx(tx).OperationIDByTenantKey(f.ctx, a.Branch.Target.TenantID, key)
	if err == nil {
		return child, source, fmt.Errorf("%w: fork retirement lost its link to the admitted operation", errs.ErrManualRecovery)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return child, source, err
	}
	return child, source, a.verifyLiveTarget(f.ctx, tx, source)
}

func (a forkCleanupAdmission) completeRetirement(ctx context.Context, tx *sql.Tx) error {
	child, status, err := machine.LoadChildOperationInTx(ctx, tx, a.Group.OperationID, a.role())
	if err != nil {
		return forkDependencyError(a.role(), err)
	}
	if status != "succeeded" {
		return fmt.Errorf("%w: fork retirement lacks its successful child receipt", errs.ErrManualRecovery)
	}
	source, err := a.retirementSource(ctx, tx)
	if err != nil {
		return err
	}
	if err = a.verifyRetirement(ctx, tx, source, child, status); err != nil {
		return err
	}
	if child.Kind == "discard" {
		return a.retireDiscard(ctx, tx, child)
	}
	return nil
}

func (a forkCleanupAdmission) verifyRetirement(ctx context.Context, tx *sql.Tx, source machine.ResourceStep, child machine.ChildOperation, linkStatus string) error {
	branch := a.Branch
	accepted, err := operation.NewInTx(tx).LoadProjectionSource(ctx, child.ID)
	if err != nil {
		return forkDependencyError(a.role(), err)
	}
	if accepted.ScopeKind != operation.ScopeTenant || accepted.ScopeID != branch.Target.TenantID || linkStatus != "pending" && (!operation.IsTerminal(linkStatus) || linkStatus != accepted.Status) {
		return fmt.Errorf("%w: fork retirement scope or outcome changed", errs.ErrManualRecovery)
	}
	if err = a.verifyRequest(source, machine.ResourceAdmission{
		Child:     operation.State{ID: child.ID, Key: accepted.Key, Result: accepted.Result},
		Kind:      child.Kind,
		Candidate: child.Candidate,
		Request:   accepted.Request,
	}); err != nil {
		return err
	}
	current, err := LoadSandbox(ctx, tx, branch.Target.ID, branch.Target.TenantID)
	if err != nil {
		return forkDependencyError(a.role(), err)
	}
	if current.Birth != branch.Target.Birth || current.SourceOperation != branch.Child.ID {
		return fmt.Errorf("%w: fork retirement lost its original placement", errs.ErrManualRecovery)
	}
	if child.Kind == "discard" {
		discard, err := machine.LoadDiscard(ctx, tx, child.ID)
		if err != nil {
			return forkDependencyError(a.role(), err)
		}
		if discard.Input.Request != a.discardRequest() || !reflect.DeepEqual(discard.Input.Source, source) || discard.Input.CurrentInstance != "" && discard.Input.CurrentInstance != branch.Instance || !forkRetirementProgress(discard.Status, discard.State.Phase, accepted.Status) {
			return fmt.Errorf("%w: fork discard differs from its original failed clone", errs.ErrManualRecovery)
		}
		if current.State != "terminated" || current.OperationID != child.ID || current.VMID != branch.Child.Candidate || current.Instance != "" {
			return fmt.Errorf("%w: fork discard lost its original tombstone", errs.ErrManualRecovery)
		}
		return nil
	}
	release, err := a.loadRelease(ctx, tx, child.ID)
	if err != nil {
		return err
	}
	if accepted.CallerRole != "root" || !forkRetirementProgress(release.Status, release.State.Phase, accepted.Status) {
		return fmt.Errorf("%w: fork release authority or outcome changed", errs.ErrManualRecovery)
	}
	if release.Status == "succeeded" {
		if current.State != "terminated" || current.OperationID != "" || current.VMID != "" || current.Instance != "" {
			return fmt.Errorf("%w: fork release lacks its retired tombstone", errs.ErrManualRecovery)
		}
		return nil
	}
	fence, err := LifecycleFence(ctx, tx, branch.Target.ID)
	if err != nil {
		return forkDependencyError(a.role(), err)
	}
	if fence != release.OperationID || current.VMID != branch.Child.Candidate || current.Instance != branch.Instance {
		return fmt.Errorf("%w: fork release lost its fenced generation", errs.ErrManualRecovery)
	}
	physical, _, err := machine.LoadChildOperationInTx(ctx, tx, child.ID, "release")
	if errors.Is(err, sql.ErrNoRows) && len(release.Input.CaptureFailures) > 0 && current.State != "terminated" {
		return nil // The lifecycle must finish its stop and capture cleanup before admitting release.
	}
	if err != nil {
		return forkDependencyError("physical release", err)
	}
	if physical.Kind != "release" || physical.Candidate != branch.Child.Candidate || current.State != "terminated" || current.OperationID != physical.ID {
		return fmt.Errorf("%w: fork release lost physical deletion custody", errs.ErrManualRecovery)
	}
	return nil
}

func (a forkCleanupAdmission) loadRelease(ctx context.Context, tx *sql.Tx, id string) (LifecycleStep, error) {
	branch := a.Branch
	release, err := LoadLifecycleStep(ctx, tx, id)
	if err != nil {
		return release, forkDependencyError(a.role(), err)
	}
	input := release.Input
	if input.OwnerTenantID != branch.Target.TenantID || input.RequestTenantID != branch.Target.TenantID || !operation.CommandRequest(input.Command).Equal(operation.CommandRequest(a.releaseRequest().Command)) {
		return release, fmt.Errorf("%w: fork release command or scope changed", errs.ErrManualRecovery)
	}
	frozen := input.Sandbox
	if frozen.Birth != branch.Target.Birth || frozen.ID != branch.Target.ID || frozen.TenantID != branch.Target.TenantID || frozen.SourceOperation != branch.Child.ID || frozen.VMID != branch.Child.Candidate || frozen.Instance != branch.Instance {
		return release, fmt.Errorf("%w: fork release differs from its original placement", errs.ErrManualRecovery)
	}
	if input.Source.OperationID != branch.Child.ID || input.Source.InputHash != branch.ResourceHash || input.SourceInstance != branch.Instance {
		return release, fmt.Errorf("%w: fork release differs from its original generation", errs.ErrManualRecovery)
	}
	return release, nil
}

// A cleanup operation stays pending while its resource step advances through running phases.
func forkRetirementProgress(status, phase, operationStatus string) bool {
	if operation.IsTerminal(status) {
		return status == operationStatus && (status == "succeeded") == (phase == "complete")
	}
	return (status == "pending" || status == "running") && !operation.IsTerminal(operationStatus) && phase != "complete"
}

// Failed births have no successful generation to release. Their exact discard
// receipt, current tombstone and original settings jointly authorize retiring the
// business fence; a missing VM by itself grants no handoff authority.
func (admission forkCleanupAdmission) retireDiscard(ctx context.Context, tx *sql.Tx, childOp machine.ChildOperation) error {
	step, branch := admission.Group, admission.Branch
	target := branch.Target
	source := branch.Child
	if childOp.Kind != "discard" || childOp.Candidate != source.Candidate {
		return fmt.Errorf("%w: fork discard receipt does not prove target retirement", errs.ErrManualRecovery)
	}

	sandbox, err := LoadSandbox(ctx, tx, target.ID, target.TenantID)
	if err != nil {
		return err
	}
	if sandbox.Birth != target.Birth || sandbox.SourceOperation != source.ID || sandbox.OperationID != childOp.ID || sandbox.State != "terminated" || sandbox.VMID != source.Candidate || sandbox.Instance != "" {
		return fmt.Errorf("%w: fork discard current tombstone changed", errs.ErrManualRecovery)
	}
	present, err := machine.CurrentVMCount(ctx, tx, source.Candidate)
	if err != nil {
		return err
	}
	if present != 0 {
		return fmt.Errorf("%w: fork discard retains a current VM", errs.ErrManualRecovery)
	}
	settings, err := loadSettingsInTx(ctx, tx, target.ID)
	if err != nil {
		return err
	}
	expected := step.Input.Settings
	expected.Generation = source.ID
	if !reflect.DeepEqual(settings, expected) {
		return fmt.Errorf("%w: undelivered fork settings changed", errs.ErrManualRecovery)
	}
	next := sandbox
	next.VMID = ""
	next.OperationID = ""
	desired := settings
	desired.ActiveEpoch = ""
	desired.Instance = ""
	desired.Deadline = time.Time{}
	desired.PausedUntil = time.Time{}
	if err = deleteFence(ctx, tx, target.ID, source.ID); err != nil {
		return err
	}
	if err = replaceSettings(ctx, tx, target.ID, settings, desired); err != nil {
		return err
	}
	if err = replaceSandbox(ctx, tx, sandbox, next); err != nil {
		return err
	}
	return nil
}

// forkBranchSpec binds the group's image and shape to the exact snapshot the
// branch restores from.
func forkBranchSpec(spec supply.ProvisionSpec, source machine.SnapshotSource) supply.ProvisionSpec {
	spec.SnapshotID = source.Snapshot.ID
	return spec
}
