package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/supply"
)

func (f *Forks) AdmitFork(ctx context.Context, principal authorization.Principal, key string, command operation.Intent) (operation.State, error) {
	var empty operation.State
	if command.Count == 0 {
		command.Count = 1
	}
	if f.opts.Guest == nil {
		return empty, errs.InvalidInput("fork requires guest effects")
	}
	if command.Action != "fork" {
		return empty, errs.InvalidInput("fork requires the fork action")
	}
	if (command.SandboxID == "") == (command.CheckpointID == "") {
		return empty, errs.InvalidInput("fork requires exactly one sandbox or checkpoint source")
	}
	if command.Count < 1 || command.Count > 32 {
		return empty, errs.InvalidInput("fork count must be 1..32")
	}
	if principal.SandboxID != "" || (!principal.Root && principal.TenantID == "") {
		return empty, errs.InvalidInput("fork requires tenant authority")
	}
	if key == "" || len(key) > 256 {
		return empty, errs.InvalidInput("fork requires a key of 1..256 bytes")
	}
	unlock := f.tenantIdempotencyLocks.Lock(principal.TenantID, key)
	defer unlock()
	if acceptedOperation, found, err := f.resumeIfAccepted(ctx, principal, key, command); found || err != nil {
		if found && err == nil && !operation.IsTerminal(acceptedOperation.Status) {
			group, lookup := LoadFork(ctx, f.store.Database, acceptedOperation.ID)
			if lookup != nil {
				return acceptedOperation, lookup
			}
			f.forkSecrets(group)
		}
		return acceptedOperation, err
	}
	draining := f.availability.IsDraining()
	if draining {
		return empty, fmt.Errorf("%w: node is draining", errs.ErrExhausted)
	}
	input := ForkInput{
		RequestTenantID: principal.TenantID,
		CallerRole:      operation.CallerRole(principal),
	}
	// Retries replay against the submitted command, before source-policy
	// inheritance normalizes the workflow copy below.
	submitted := operation.SanitizedCommand(command)
	if command.CheckpointID != "" {
		checkpoint, err := LoadPublicSnapshot(ctx, f.store.Database, principal.TenantID, command.CheckpointID)
		if errors.Is(err, sql.ErrNoRows) {
			return empty, errs.ErrNotFound
		}
		if err != nil {
			return empty, err
		}
		source, err := f.proofs.LoadSnapshotSourceForRestore(ctx, f.store.Database, checkpoint.TenantID, checkpoint.SnapshotID)
		if err != nil {
			return empty, err
		}
		input.OwnerTenantID = checkpoint.TenantID
		input.Snapshot = &source
		input.Checkpoint = &checkpoint
		input.Spec = supply.ProvisionSpec{
			TenantID:   checkpoint.TenantID,
			Image:      source.Snapshot.Manifest.Config.Image,
			Shape:      source.Snapshot.Manifest.Config.Shape,
			SnapshotID: checkpoint.SnapshotID,
		}
	} else {
		sandbox, err := LoadSandbox(ctx, f.store.Database, command.SandboxID, principal.TenantID)
		if errors.Is(err, sql.ErrNoRows) {
			return empty, errs.ErrNotFound
		}
		if err != nil {
			return empty, err
		}
		if sandbox.State != "running" && sandbox.State != "paused" {
			return empty, fmt.Errorf("%w: sandbox is not forkable", errs.ErrConflict)
		}
		settings, err := LoadSettings(ctx, f.store.Database, sandbox.ID)
		if err != nil {
			return empty, err
		}
		if err = f.catalog.RequireUnfenced(ctx, sandbox.ID); err != nil {
			return empty, err
		}
		input.SourceSandbox = &sandbox
		input.OwnerTenantID = sandbox.TenantID
		if command.Policy.Mode == "" {
			command.Policy = settings.Policy
		}
		if sandbox.State == "paused" {
			source, err := f.proofs.LoadSnapshotSourceForRestore(ctx, f.store.Database, sandbox.TenantID, sandbox.SnapshotID)
			if err != nil {
				return empty, err
			}
			input.Snapshot = &source
			input.Spec = supply.ProvisionSpec{
				TenantID:   sandbox.TenantID,
				Image:      source.Snapshot.Manifest.Config.Image,
				Shape:      source.Snapshot.Manifest.Config.Shape,
				SnapshotID: sandbox.SnapshotID,
			}
		} else {
			public, err := f.catalog.Get(ctx, principal, sandbox.ID)
			if err != nil {
				return empty, err
			}
			source, err := f.catalog.ReadyInstanceForData(ctx, public)
			if err != nil {
				return empty, err
			}
			input.Source = &source
			input.Spec = supply.ProvisionSpec{
				TenantID: sandbox.TenantID,
				Image:    source.Input.Resource.Config.Image,
				Shape:    source.Input.Resource.Config.Shape,
			}
		}
	}
	prepared, err := f.admissionPolicy.PrepareCommand(principal, command)
	if err != nil {
		return empty, err
	}
	if input.Snapshot != nil {
		if err = machine.VerifyRestoreSourceFiles(*input.Snapshot); err != nil {
			return empty, err
		}
	}
	if err = f.opts.Backend.ValidateHostConfig(ctx, input.Spec.Config()); err != nil {
		return empty, err
	}
	manifest, err := image.LoadManifest(ctx, f.store.Database, input.Spec.Image)
	if err != nil {
		return empty, err
	}
	if err = image.VerifyFiles(manifest, filepath.Join(f.store.Directory, "images", manifest.Digest[7:])); err != nil {
		return empty, err
	}
	parent := operation.State{
		ID:     operation.NewID("op-"),
		Key:    key,
		Status: "pending",
	}
	prepared.Settings.Generation = parent.ID
	input.Command = prepared.Command
	input.Settings = prepared.Settings
	for range command.Count {
		target := ownership.Sandbox{
			ID:          operation.NewID("sandbox_"),
			TenantID:    input.OwnerTenantID,
			OperationID: parent.ID,
			State:       "provisioning",
			Identity:    NewSandboxBirth(input.Spec, ""),
		}
		input.Targets = append(input.Targets, target)
	}
	parent.Result.SandboxIDs = forkTargetIDs(input)
	parent.Result.SandboxID = parent.Result.SandboxIDs[0]
	if input.Snapshot != nil {
		parent.Result.SnapshotID = input.Snapshot.Snapshot.ID
	}
	free, err := loom.FreeBytes(f.store.Directory)
	if err != nil {
		return empty, err
	}
	link := &forkAdmission{
		admissionGate: f.admissionGate,
		proofs:        f.proofs,
		capacity:      f.opts.Capacity,
		credentials:   f.store.Credentials,
		Parent:        parent,
		Submitted:     submitted,
		Input:         input,
		CallerRole:    operation.CallerRole(principal),
		Free:          free,
	}
	if input.Source != nil {
		captures := f.captures
		child, err := captures.AdmitForParent(ctx, machine.CaptureRequest{
			TenantID:         input.OwnerTenantID,
			Key:              parent.ID + ":capture",
			SandboxID:        input.SourceSandbox.ID,
			ExpectedInstance: input.Source.State.Witness,
		}, link)
		if child.ID == "" {
			return empty, err
		}
		parent.Result.SnapshotID = child.Result.SnapshotID
		if err != nil {
			return parent, err
		}
	} else {
		if err = f.admitForkSnapshot(ctx, link); err != nil {
			return empty, err
		}
	}
	f.registry.SetOperationSecrets(parent.ID, prepared.Secrets)
	if err = f.fault("fork_admitted"); err != nil {
		return parent, err
	}
	f.dispatch(parent.ID)
	return parent, nil
}

func (f *Forks) admitForkSnapshot(ctx context.Context, parent *forkAdmission) error {
	f.storeWriteMu.Lock()
	defer f.storeWriteMu.Unlock()
	if err := f.admissionGate.Check(); err != nil {
		return err
	}
	tx, err := f.store.Database.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err = parent.admitIntent(ctx, tx); err != nil {
		return err
	}
	if err = f.fault("fork_admission_before_commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return nil
}

func (admission *forkAdmission) admitIntent(ctx context.Context, tx *sql.Tx) error {
	input := admission.Input
	if err := admission.admissionGate.Check(); err != nil {
		return err
	}
	if input.SourceSandbox != nil {
		current, err := LoadSandbox(ctx, tx, input.SourceSandbox.ID, input.OwnerTenantID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, *input.SourceSandbox) {
			return fmt.Errorf("%w: fork source sandbox changed before admission", errs.ErrConflict)
		}
		_, err = LifecycleFence(ctx, tx, current.ID)
		if err == nil {
			return fmt.Errorf("%w: fork source is configuration fenced", errs.ErrConflict)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	if input.Checkpoint != nil {
		current, err := LoadPublicSnapshotInTx(ctx, tx, input.OwnerTenantID, input.Checkpoint.ID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, *input.Checkpoint) {
			return fmt.Errorf("%w: fork source checkpoint changed before admission", errs.ErrConflict)
		}
	}
	if input.Snapshot != nil {
		current, err := admission.proofs.LoadSnapshotSourceForRestoreInTx(ctx, tx, input.OwnerTenantID, input.Snapshot.Snapshot.ID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, *input.Snapshot) {
			return fmt.Errorf("%w: fork source snapshot changed before admission", errs.ErrConflict)
		}
	}
	// The frozen command is the admitted business view after source-policy
	// inheritance; the submitted copy keeps the raw retry identity.
	frozen := operation.CommandRequest(input.Command)
	frozen.Submitted = &admission.Submitted
	payload := operation.Encode(input)
	state := ForkState{
		Phase: "admitted",
	}
	if input.Snapshot != nil {
		state.Phase = "captured"
		state.Snapshot = input.Snapshot
	}
	operations := operation.NewInTx(tx)
	if err := operations.RecordAdmission(ctx, operation.Admission{
		ID:         admission.Parent.ID,
		ScopeKind:  "tenant",
		ScopeID:    input.RequestTenantID,
		Key:        admission.Parent.Key,
		CallerRole: admission.CallerRole,
		Request:    frozen,
		Status:     "pending",
		Result:     admission.Parent.Result,
	}); err != nil {
		return err
	}
	if err := operation.InsertPhaseStep(ctx, tx, operation.PhaseIntent{
		OperationID:         admission.Parent.ID,
		StepKey:             "fork_group",
		Action:              "fork",
		Input:               payload,
		CandidateResourceID: admission.Parent.ID,
		ExpectedInstance:    "",
		Status:              "pending",
		Phase:               state.Phase,
		ImageDigest:         input.Spec.Image,
		Progress:            operation.Encode(forkProgressDoc{}),
	}); err != nil {
		return err
	}
	if err := admission.reserveTargets(ctx, tx); err != nil {
		return err
	}
	if input.Snapshot != nil {
		return machine.PinSnapshotSource(ctx, tx, machine.SourceLease{
			SnapshotID:  input.Snapshot.Snapshot.ID,
			OperationID: admission.Parent.ID,
			StepKey:     "fork_group",
		})
	}
	return nil
}

type forkBudget struct {
	Bytes   int64
	Memory  int64
	Storage int64
	CPUs    int
}

func forkFunding(input ForkInput) forkBudget {
	shape := input.Spec.Shape
	count := int64(len(input.Targets))
	return forkBudget{
		Bytes:   count * ((2*(shape.MemoryMiB+shape.DiskMiB) + 64) << 20),
		Memory:  count * (shape.MemoryMiB + 128),
		Storage: count * shape.DiskMiB,
		CPUs:    int(count) * shape.VCPUs,
	}
}

func (admission *forkAdmission) reserveTargets(ctx context.Context, tx *sql.Tx) error {
	acceptedOperation, input := admission.Parent, admission.Input
	free, capacity := admission.Free, admission.capacity
	budget := forkFunding(input)
	limits, err := authorization.LoadTenantLimits(ctx, tx, input.OwnerTenantID)
	if err != nil {
		return err
	}
	usage, err := quota.TenantUsage(ctx, tx, input.OwnerTenantID)
	if err != nil {
		return err
	}
	var captureStorage, captureBytes int64
	if input.Source != nil {
		shape := input.Spec.Shape
		captureStorage = shape.MemoryMiB + shape.DiskMiB
		captureBytes = (2*shape.MemoryMiB + shape.DiskMiB + 224) << 20
	}
	if limits.MaxSandboxes < 0 || limits.MaxStorageMiB < 0 || usage.Slots > limits.MaxSandboxes || int64(len(input.Targets)) > limits.MaxSandboxes-usage.Slots || usage.StorageMiB > limits.MaxStorageMiB || budget.Storage+captureStorage > limits.MaxStorageMiB-usage.StorageMiB {
		return fmt.Errorf("%w: fork batch exceeds tenant quota", errs.ErrExhausted)
	}
	reserved, err := quota.HostUsage(ctx, tx)
	if err != nil {
		return err
	}
	if reserved.Bytes > free || capacity.SafetyBytes > free-reserved.Bytes || budget.Bytes+captureBytes > free-reserved.Bytes-capacity.SafetyBytes || reserved.MemoryMiB > capacity.MaxMemoryMiB || budget.Memory > capacity.MaxMemoryMiB-reserved.MemoryMiB || reserved.CPUs > int64(capacity.MaxVCPUs) || int64(budget.CPUs) > int64(capacity.MaxVCPUs)-reserved.CPUs {
		return fmt.Errorf("%w: fork batch exceeds host budget", errs.ErrExhausted)
	}
	for _, target := range input.Targets {
		if err := insertSandbox(ctx, tx, target); err != nil {
			return err
		}
		if err := ensureSandboxCredential(ctx, admission.credentials, tx, target.TenantID, target.ID); err != nil {
			return err
		}
		if err := insertSettings(ctx, tx, target.ID, input.Settings); err != nil {
			return err
		}
		if err := quota.AddCost(ctx, tx, quota.Cost{
			CostIdentity: quota.CostIdentity{
				TenantID:        target.TenantID,
				Kind:            "sandbox_slot",
				Key:             target.ID,
				SourceOperation: acceptedOperation.ID,
			},
			Slots: 1,
		}); err != nil {
			return err
		}
	}
	// The group step freezes the whole batch peak; each branch then replaces its
	// share with its own VM runtime and restore peak in the allocator transaction.
	if err := quota.SetStepHostCharge(ctx, tx, acceptedOperation.ID, "fork_group", quota.HostBound{
		Bytes:     budget.Bytes,
		MemoryMiB: budget.Memory,
		CPUs:      int64(budget.CPUs),
	}); err != nil {
		return err
	}
	if err := quota.AddCost(ctx, tx, quota.Cost{
		CostIdentity: quota.CostIdentity{
			TenantID:        input.OwnerTenantID,
			Kind:            "pending_storage",
			Key:             acceptedOperation.ID + ":fork_group",
			SourceOperation: acceptedOperation.ID,
		},
		StorageMiB: budget.Storage,
	}); err != nil {
		return err
	}
	// The branch rows inserted above and their frozen staging budgets carry the
	// forecast from here; the group's own forecast is retired by the allocator.
	return nil
}

// consumeForkForecast removes only the forecast. Real branch rows replace it in
// this same transaction, so neither storage nor host responsibility lapses.
func consumeForkForecast(ctx context.Context, tx *sql.Tx, step ForkStep) error {
	budget := forkFunding(step.Input)
	if err := quota.ClearStepHostCharge(ctx, tx, step.OperationID, "fork_group", quota.HostBound{
		Bytes:     budget.Bytes,
		MemoryMiB: budget.Memory,
		CPUs:      int64(budget.CPUs),
	}); err != nil {
		return err
	}
	// The forecast is only ever held by this group step; the caller proves that
	// the batch either converted it into branch budgets or admitted no branch,
	// then retires it with the exact frozen amount.
	forecast := quota.CostIdentity{
		TenantID:        step.Input.OwnerTenantID,
		Kind:            "pending_storage",
		Key:             step.OperationID + ":fork_group",
		SourceOperation: step.OperationID,
	}
	count, err := machine.CountCostHolders(ctx, tx, forecast)
	if err == nil && count == 1 {
		count, err = machine.CountCostHolder(ctx, tx, forecast, machine.CostHolder{
			Kind: "engine_dependency",
			ID:   step.OperationID + ":fork_group",
		})
	}
	if err != nil || count != 1 {
		return fmt.Errorf("fork forecast custody changed: %v", err)
	}
	return quota.RetireMatchingCost(ctx, tx, quota.Cost{
		CostIdentity: forecast,
		StorageMiB:   budget.Storage,
	})
}

func retireUnallocatedFork(ctx context.Context, tx *sql.Tx, step ForkStep) error {
	if len(step.State.Children) != 0 {
		return fmt.Errorf("allocated fork cannot retire a forecast")
	}
	if err := consumeForkForecast(ctx, tx, step); err != nil {
		return err
	}
	for _, target := range step.Input.Targets {
		current, err := LoadSandbox(ctx, tx, target.ID, target.TenantID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, target) {
			return fmt.Errorf("%w: unallocated fork placement changed", errs.ErrManualRecovery)
		}
		links, err := dbgen.New(tx).CountForkBranchLinks(ctx, step.OperationID)
		if err != nil {
			return err
		}
		if links != 0 {
			return fmt.Errorf("%w: unallocated fork retains a branch dependency", errs.ErrManualRecovery)
		}
		terminated := current
		terminated.State = "terminated"
		terminated.OperationID = ""
		if err = replaceSandbox(ctx, tx, current, terminated); err != nil {
			return err
		}
		slot := quota.CostIdentity{
			TenantID:        target.TenantID,
			Kind:            "sandbox_slot",
			Key:             target.ID,
			SourceOperation: step.OperationID,
		}
		if count, err := machine.CountCostHolders(ctx, tx, slot); err != nil || count != 0 {
			return fmt.Errorf("unallocated fork slot custody changed: %v", err)
		}
		if err = quota.RetireMatchingCost(ctx, tx, quota.Cost{
			CostIdentity: slot,
			Slots:        1,
		}); err != nil {
			return err
		}
	}
	return nil
}
