package sandbox

import (
	"database/sql"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

func (l *Lifecycle) markPauseCaptured(step *LifecycleStep, capture machine.CaptureStep) error {
	l.storeWriteMu.Lock()
	defer l.storeWriteMu.Unlock()
	tx, err := l.store.Database.BeginTx(l.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err = l.lifecycleProof(l.ctx, tx, *step); err != nil {
		return err
	}
	current, err := machine.LoadCaptureInTx(l.ctx, tx, capture.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, capture) || capture.Status != "succeeded" || capture.State.Phase != "complete" || capture.State.ResumeRequired || capture.Input.Source.State.Witness != step.Input.Sandbox.Instance {
		return fmt.Errorf("pause lacks original published capture")
	}
	snapshot := capture.Input.Snapshot
	next := LifecycleState{
		Phase:      "captured",
		SnapshotID: snapshot.ID,
	}
	if err = quota.AddResourceReference(l.ctx, tx, quota.ResourceReference{
		Kind:       "snapshot",
		ID:         snapshot.ID,
		HolderKind: "sleep",
		HolderID:   step.Input.Sandbox.ID,
	}); err != nil {
		return err
	}
	if err = quota.AddCostReference(l.ctx, tx, quota.CostReference{
		TenantID:   step.Input.OwnerTenantID,
		Kind:       "snapshot",
		Key:        snapshot.ID,
		HolderKind: "active_use",
		HolderID:   "sleep:" + step.Input.Sandbox.ID,
	}); err != nil {
		return err
	}
	if err = transitionLifecycle(l.ctx, tx, *step, next, "running"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	step.State = next
	step.Status = "running"
	if err = l.store.Checkpoint(); err != nil {
		return err
	}
	return l.fault("pause_captured")
}

func (l *Lifecycle) runPause(step LifecycleStep) error {
	childOp, err := l.runChildOperation(step.OperationID, "capture")
	if err != nil {
		return err
	}
	capture, err := machine.LoadCapture(l.ctx, l.store.Database, childOp.ID)
	if err != nil {
		return err
	}
	if step.State.Phase == "admitted" {
		if err = l.markPauseCaptured(&step, capture); err != nil {
			return err
		}
	}
	if step.State.Phase != "captured" {
		return fmt.Errorf("unsupported pause phase")
	}
	l.registry.CloseSandboxConnections(step.Input.Sandbox.ID)
	if err = l.activations.RevokeEgressBinding(step.Input.Sandbox.ID); err != nil {
		return err
	}
	if _, _, lookup := machine.LoadChildOperation(l.ctx, l.store.Database, step.OperationID, "release"); lookup == sql.ErrNoRows {
		admission := &LifecycleAdmission{
			Proofs: l.proofs.Snapshots(),
			Parent: operation.State{
				ID: step.OperationID,
			},
			Input: step.Input,
			Role:  "release",
		}
		if _, err = l.vmReclamation.AdmitReleaseForParent(l.ctx, machine.ReleaseRequest{
			TenantID:  step.Input.OwnerTenantID,
			Key:       step.OperationID + ":release",
			SandboxID: step.Input.Sandbox.ID,
		}, admission); err != nil {
			return err
		}
	} else if lookup != nil {
		return lookup
	}
	if _, err = l.runChildOperation(step.OperationID, "release"); err != nil {
		return err
	}
	return l.completePause(step)
}

func (l *Lifecycle) completePause(step LifecycleStep) error {
	l.storeWriteMu.Lock()
	defer l.storeWriteMu.Unlock()
	tx, err := l.store.Database.BeginTx(l.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err = l.lifecycleProof(l.ctx, tx, step); err != nil {
		return err
	}
	childOp, status, err := machine.LoadChildOperationInTx(l.ctx, tx, step.OperationID, "release")
	if err != nil {
		return err
	}
	if status != "succeeded" {
		return errs.ErrInterrupted
	}
	released, err := machine.LoadResourceStepInTx(l.ctx, tx, childOp.ID)
	if err != nil {
		return err
	}
	if released.Status != "succeeded" || released.State.Phase != "complete" || released.Input.SlotDestination == nil || released.Input.SlotDestination.SnapshotID != step.State.SnapshotID {
		return fmt.Errorf("pause source deletion proof missing")
	}

	sandbox, err := LoadSandbox(l.ctx, tx, step.Input.Sandbox.ID, step.Input.OwnerTenantID)
	if err != nil {
		return err
	}
	if sandbox.State != "terminated" || sandbox.OperationID != released.OperationID || sandbox.Instance != step.Input.Sandbox.Instance || sandbox.SourceOperation != step.Input.Source.OperationID {
		return fmt.Errorf("pause current source ownership changed")
	}
	instances, err := machine.CurrentVMCount(l.ctx, tx, sandbox.VMID)
	if err != nil || instances != 0 {
		return fmt.Errorf("pause source resource still present: %v", err)
	}
	oldSandbox := sandbox
	sandbox.State = "paused"
	sandbox.SnapshotID = step.State.SnapshotID
	sandbox.VMID = ""
	sandbox.Instance = ""
	sandbox.OperationID = ""
	settings := step.Input.Settings
	settings.Generation = step.OperationID
	settings.Instance = ""
	settings.ActiveEpoch = ""
	settings.Deadline = time.Time{}
	settings.PausedUntil = time.Now().UTC().Add(l.opts.PausedTTL)
	next := step.State
	next.Phase = "complete"
	if err = replaceSandbox(l.ctx, tx, oldSandbox, sandbox); err != nil {
		return err
	}
	if err = replaceSettings(l.ctx, tx, sandbox.ID, step.Input.Settings, settings); err != nil {
		return err
	}
	if err = store.RequireOne(dbgen.New(tx).DeleteFence(l.ctx, dbgen.DeleteFenceParams{
		SandboxID:   sandbox.ID,
		OperationID: step.OperationID,
	})); err != nil {
		return err
	}
	if step.Status != "running" {
		return fmt.Errorf("pause completion requires running lifecycle")
	}
	if err = transitionLifecycle(l.ctx, tx, step, next, "succeeded"); err != nil {
		return err
	}
	if err = l.fault("pause_completion_before_commit"); err != nil {
		return err
	}
	if err = l.committer.Complete(tx, operation.Outcome{
		ID:          step.OperationID,
		AdoptResult: true,
	}); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return l.store.Checkpoint()
}
