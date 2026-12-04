package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

// AdmitRelease revokes the logical sandbox and gives cleanup an independent
// intent. An immutable successful source witness is required; unresolved or
// failed generation attempts retain their responsibility for review.
func (vr *VMReclamation) AdmitRelease(ctx context.Context, request ReleaseRequest) (workflow.State, error) {
	return vr.AdmitReleaseForParent(ctx, request, nil)
}

func (vr *VMReclamation) AdmitReleaseForParent(ctx context.Context, request ReleaseRequest, parent ResourceParent) (workflow.State, error) {
	var empty workflow.State
	if request.Key == "" || len(request.Key) > 256 || request.TenantID == "" || request.SandboxID == "" {
		return empty, fmt.Errorf("%w: tenant, sandbox and a key of 1..256 bytes are required", errs.ErrInvalid)
	}
	frozen := request.operationRequest()
	var accepted, conflictState workflow.State
	replayed := false
	err := store.WithWriteTxIf(ctx, vr.store.Database, func() error {
		if vr.lifetime.Closing() || vr.store.ManualRecovery {
			return fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
		}
		return nil
	}, func(tx *sql.Tx) error {
		operations := workflow.NewInTx(tx)
		if existing, found, err := operations.FindByIdempotencyKey(ctx, workflow.Scope{
			Kind: "tenant",
			ID:   request.TenantID,
		}, request.Key, frozen); found || err != nil {
			if err != nil {
				conflictState = existing
				return err
			}
			accepted = existing
			replayed = true
			return nil
		}
		record, err := vr.collaborator.ReadSandbox(ctx, tx, request.SandboxID, request.TenantID)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: sandbox not found", errs.ErrNotFound)
		}
		if err != nil {
			return err
		}
		if err = AllocationCleanupFence(ctx, tx, record.VMID, parent); err != nil {
			return err
		}
		if record.State == "terminated" {
			return fmt.Errorf("%w: reuse the admitted release key", errs.ErrConflict)
		}
		source, err := LoadResourceStepInTx(ctx, tx, record.SourceOperation)
		if err != nil {
			return err
		}
		if err = vr.validateStep(source); err != nil {
			return err
		}
		if !source.hasCompletedGenerationWitness() {
			return fmt.Errorf("%w: release requires the frozen successful generation witness", errs.ErrManualRecovery)
		}
		if source.State.Witness != source.Input.Resource.Instance || source.State.Witness != record.Instance {
			return fmt.Errorf("%w: release source witness differs from the sandbox instance", errs.ErrManualRecovery)
		}
		if source.Input.SandboxID != record.ID || source.Input.TenantID != record.TenantID || source.Candidate != record.VMID {
			return fmt.Errorf("%w: release source differs from sandbox ownership", errs.ErrManualRecovery)
		}
		currentMachine, instance, owner, err := LoadVMInTx(ctx, tx, source)
		if err != nil {
			return err
		}
		if instance != source.State.Witness || owner != "" || !currentMachine.Verified || currentMachine.Deleting {
			return fmt.Errorf("%w: release current ownership differs from the historical witness", errs.ErrManualRecovery)
		}

		generationCount, err := RetainedGenerationCount(ctx, tx, record.VMID)
		if err != nil {
			return err
		}
		owners, err := CountVMOwnerHolders(ctx, tx, record.VMID)
		if err != nil {
			return err
		}
		warm, err := vr.usage.VMUsers(ctx, tx, record.VMID)
		if err != nil {
			return err
		}
		captures, err := loadPendingReleaseCaptures(ctx, tx, record.VMID, source.State.Witness)
		if err != nil {
			return err
		}
		generations, err := vr.proofs.CleanupGenerations(ctx, tx, source, CostHolder{
			Kind: "active_use",
			ID:   "sandbox:" + record.ID,
		})
		if err != nil {
			return err
		}
		if err = vr.proofs.VerifyGeneration(ctx, tx, source); err != nil {
			return err
		}
		if err = checkGenerationCounts(ctx, tx, source, generations); err != nil {
			return err
		}
		if generationCount != int64(len(generations)) || warm != 0 || owners != 1 {
			return fmt.Errorf("%w: cold release has additional or missing resource responsibilities (generations=%d/%d warm=%d owners=%d)", errs.ErrManualRecovery, generationCount, len(generations), warm, owners)
		}
		state := workflow.State{
			ID:     workflow.NewID("op-"),
			Key:    request.Key,
			Status: "pending",
			Result: workflow.Result{
				SandboxID: record.ID,
				VMID:      record.VMID,
			},
		}
		budget, err := vr.collaborator.CurrentSlotBudget(ctx, tx, record, source)
		if err != nil {
			return err
		}
		input := source.Input
		input.SlotBudget = budget
		input.SlotAssignment = record.SlotAssignment
		input.Captures = captures
		input.SourceOperation = source.OperationID
		input.DiskIdentity = source.State.DiskIdentity
		input.RestoreMaterials = copyRestoreMaterials(source.State.Materials)
		if authority, ok := parent.(ReleaseParentAuthority); ok {
			destination, selected, err := authority.ReleaseDestination(ctx, tx, record, source)
			if err != nil {
				return err
			}
			if selected {
				input.SlotDestination = destination
			}
		}
		if err = AdmitResourceParent(ctx, tx, parent, ResourceAdmission{
			Child:     state,
			Kind:      "release",
			Candidate: record.VMID,
			Request:   frozen,
		}); err != nil {
			return err
		}
		if err = operations.RecordAdmission(ctx, workflow.Admission{
			ID:        state.ID,
			ScopeKind: "tenant",
			ScopeID:   request.TenantID,
			Key:       request.Key,
			Request:   frozen,
			Result:    state.Result,
		}); err != nil {
			return err
		}
		payload := workflow.Encode(input)
		if err = AdmitProvisionIntent(ctx, tx, ProvisionIntent{
			OperationID:      state.ID,
			Action:           "release",
			ExpectedInstance: source.State.Witness,
			Input:            input,
		}); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).InsertCleanupIntent(ctx, dbgen.InsertCleanupIntentParams{
			ID:           "cleanup:" + state.ID,
			OperationID:  state.ID,
			ResourceKind: "vm",
			ResourceID:   record.VMID,
			StepKey:      "resource",
			WitnessHash:  workflow.Digest(payload),
		})); err != nil {
			return err
		}
		if err = vr.collaborator.TerminateSandbox(ctx, tx, SandboxTermination{
			Sandbox:     record,
			OperationID: state.ID,
			TenantID:    record.TenantID,
		}); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).ClaimForDeletion(ctx, dbgen.ClaimForDeletionParams{
			ID:       record.VMID,
			Instance: source.State.Witness,
			Owner: sql.NullString{
				String: state.ID,
				Valid:  true,
			},
		})); err != nil {
			return err
		}
		// The release step's own cleanup registration, the sandbox tombstone and the
		// VM claim above are the handoff: the slot and every generation disk are held
		// by this step from here on, so no separate cost reference is transferred.
		for _, capture := range captures {
			if err = store.RequireOne(dbgen.New(tx).TransferPendingCleanup(ctx, dbgen.TransferPendingCleanupParams{
				ID:          "capture:" + capture.OperationID,
				OperationID: capture.OperationID,
			})); err != nil {
				return err
			}
		}
		parentStatus, result, err := operations.StatusAndResult(ctx, source.OperationID)
		if err != nil {
			return err
		}
		if err = vr.fault("release_before_commit"); err != nil {
			return err
		}
		if !workflow.IsTerminal(parentStatus) {
			result.Error = "released before sandbox delivery"
			if err = vr.finalizer.Apply(ctx, tx, workflow.Fail(source.OperationID, result)); err != nil {
				return err
			}
		}
		accepted = state
		return nil
	})
	if err != nil {
		return conflictState, err
	}
	if replayed {
		if !workflow.IsTerminal(accepted.Status) {
			vr.dispatcher.Dispatch(accepted.ID)
		}
		return accepted, nil
	}
	if err = vr.fault("release_admitted"); err != nil {
		return accepted, err
	}
	vr.dispatcher.Dispatch(accepted.ID)
	return accepted, nil
}

func (source *ResourceStep) hasCompletedGenerationWitness() bool {
	switch source.Action {
	case "cold_start", "clone", "restore":
	default:
		return false
	}
	if source.Status != "succeeded" || source.State.Phase != "complete" {
		return false
	}
	return source.State.Witness != "" && source.State.Observation != nil && source.State.DiskIdentity != nil
}

func (vr *VMReclamation) releaseProof(tx *sql.Tx, step ResourceStep) (VMRecord, error) {
	queries := dbgen.New(tx)
	source, err := LoadResourceStepInTx(vr.ctx, tx, step.Input.SourceOperation)
	if err != nil {
		return VMRecord{}, err
	}
	if !source.hasCompletedGenerationWitness() || source.Input.SourceOperation != "" {
		return VMRecord{}, fmt.Errorf("release lost its immutable source witness")
	}
	if source.State.Witness != step.ExpectedInstance || source.State.Witness != step.Input.Resource.Instance {
		return VMRecord{}, fmt.Errorf("release instance differs from its source witness")
	}
	if source.Input.TenantID != step.Input.TenantID || source.Input.SandboxID != step.Input.SandboxID || source.Candidate != step.Candidate {
		return VMRecord{}, fmt.Errorf("release tenant, sandbox or VM differs from its source")
	}
	expected := source.Input
	expected.Captures = step.Input.Captures
	expected.SourceOperation = source.OperationID
	expected.DiskIdentity = source.State.DiskIdentity
	expected.RestoreMaterials = copyRestoreMaterials(source.State.Materials)
	expected.SlotDestination = step.Input.SlotDestination
	expected.SlotBudget = step.Input.SlotBudget
	expected.SlotAssignment = step.Input.SlotAssignment
	if err = vr.collaborator.VerifyReleaseDestination(vr.ctx, tx, step); err != nil {
		return VMRecord{}, err
	}
	if !reflect.DeepEqual(expected, step.Input) {
		return VMRecord{}, fmt.Errorf("release input differs from its frozen source")
	}
	currentMachine, instance, owner, err := LoadVMInTx(vr.ctx, tx, step)
	if err != nil {
		return currentMachine, err
	}
	if !currentMachine.Deleting || owner != step.OperationID || instance != step.ExpectedInstance {
		return currentMachine, fmt.Errorf("release lost current instance ownership")
	}
	record, err := vr.collaborator.ReadSandbox(vr.ctx, tx, step.Input.SandboxID, step.Input.TenantID)
	if err != nil {
		return currentMachine, err
	}
	budget, budgetErr := vr.collaborator.CurrentSlotBudget(vr.ctx, tx, record, source)
	if budgetErr != nil {
		return VMRecord{}, budgetErr
	}
	if budget != step.Input.SlotBudget || !reflect.DeepEqual(record.SlotAssignment, step.Input.SlotAssignment) {
		return VMRecord{}, fmt.Errorf("release slot assignment differs from current owner")
	}
	if record.OperationID != step.OperationID || record.SourceOperation != step.Input.SourceOperation || record.State != "terminated" || record.Instance != step.ExpectedInstance || record.VMID != step.Candidate {
		return currentMachine, fmt.Errorf("release cleanup destination changed")
	}
	operations := workflow.NewInTx(tx)
	cleanup, err := dbgen.New(tx).GetPendingCleanupBody(vr.ctx, dbgen.GetPendingCleanupBodyParams{
		ID:          "cleanup:" + step.OperationID,
		OperationID: step.OperationID,
	})
	if err != nil {
		return currentMachine, err
	}
	if cleanup != step.Hash {
		return currentMachine, fmt.Errorf("cleanup frozen input changed")
	}
	projection, err := operations.LoadProjectionSource(vr.ctx, step.OperationID)
	if err != nil {
		return currentMachine, err
	}
	result := projection.Result
	tenant := projection.ScopeID
	original := ReleaseRequest{
		TenantID:  step.Input.TenantID,
		Key:       projection.Key,
		SandboxID: record.ID,
	}
	if !projection.Request.Equal(original.operationRequest()) || projection.ScopeKind != "tenant" || projection.ScopeID != step.Input.TenantID || workflow.IsTerminal(projection.Status) || result.SandboxID != record.ID || result.VMID != step.Candidate {
		return currentMachine, fmt.Errorf("release operation identity changed")
	}
	if err = vr.validateStep(source); err != nil {
		return currentMachine, err
	}
	if err = VerifyVersion(vr.ctx, tx, source); err != nil {
		return currentMachine, err
	}
	if step.ExpectedInstance != source.Input.Resource.Instance || source.State.Observation == nil {
		return currentMachine, fmt.Errorf("release instance birth proof changed")
	}
	if err = VerifyInstance(vr.ctx, tx, source.OperationID, source.Input.Resource, source.State.Observation); err != nil {
		return currentMachine, err
	}
	if err = checkTransferredCaptures(vr.ctx, tx, step); err != nil {
		return currentMachine, err
	}
	generations, err := vr.proofs.CleanupGenerations(vr.ctx, tx, source, CostHolder{
		Kind: "cleanup",
		ID:   step.OperationID + ":resource",
	})
	if err != nil {
		return currentMachine, err
	}
	if err = checkGenerationCounts(vr.ctx, tx, source, generations); err != nil {
		return currentMachine, err
	}
	shape := step.Input.Resource.Config.Shape
	vmBytes := step.Input.RuntimeBytes
	expectedBacking := 0
	for _, generation := range generations {
		if generation.State.BackingReady {
			expectedBacking++
		}
	}
	type namedCheck struct {
		name string
		want int64
		fn   func() (int64, error)
	}
	checks := []namedCheck{
		{
			name: "vm host charge",
			want: 1,
			fn: func() (int64, error) {
				return CountVMHostCharge(vr.ctx, tx, step.Candidate, quota.HostBound{
					Bytes:     vmBytes,
					MemoryMiB: shape.MemoryMiB + 128,
					CPUs:      int64(shape.VCPUs),
				})
			},
		},
		{
			name: "unfinished vm cleanup count",
			want: 1,
			fn: func() (int64, error) {
				return queries.CountUnfinishedCleanupResource(vr.ctx, dbgen.CountUnfinishedCleanupResourceParams{
					ResourceKind: "vm",
					ResourceID:   step.Candidate,
				})
			},
		},
		{
			name: "vm owner holders",
			want: 1,
			fn: func() (int64, error) {
				return CountVMOwnerHolders(vr.ctx, tx, step.Candidate)
			},
		},
		{
			name: "vm image holder",
			want: 1,
			fn: func() (int64, error) {
				return countVMImageHolder(vr.ctx, tx, step.Candidate, step.Input.Resource.Config.Image)
			},
		},
		{
			name: "vm_disk cost",
			want: 1,
			fn: func() (int64, error) {
				return quota.CountMatchingCost(vr.ctx, tx, quota.Cost{
					CostIdentity: quota.CostIdentity{
						TenantID:        tenant,
						Kind:            "vm_disk",
						Key:             step.Input.DiskKey,
						SourceOperation: step.Input.SourceOperation,
					},
					StorageMiB: shape.DiskMiB,
				})
			},
		},
		{
			name: "slot cost",
			want: 1,
			fn: func() (int64, error) {
				return quota.CountMatchingCost(vr.ctx, tx, quota.Cost{
					CostIdentity: quota.CostIdentity{
						TenantID:        tenant,
						Kind:            step.Input.SlotBudget.Kind,
						Key:             record.ID,
						SourceOperation: step.Input.SlotOperation,
					},
					Slots: step.Input.SlotBudget.Units,
				})
			},
		},
		{
			name: "retained vm generations",
			want: int64(len(generations)),
			fn: func() (int64, error) {
				return queries.CountGenerations(vr.ctx, step.Candidate)
			},
		},
		{
			name: "retained vm backings",
			want: int64(expectedBacking),
			fn: func() (int64, error) {
				return queries.CountVMBackings(vr.ctx, step.Candidate)
			},
		},
		{
			name: "warm vm users",
			want: 0,
			fn: func() (int64, error) {
				return vr.usage.VMUsers(vr.ctx, tx, step.Candidate)
			},
		},
	}
	for _, charge := range []quota.CostIdentity{
		{
			TenantID:        tenant,
			Kind:            "vm_disk",
			Key:             step.Input.DiskKey,
			SourceOperation: step.Input.SourceOperation,
		},
		{
			TenantID:        tenant,
			Kind:            step.Input.SlotBudget.Kind,
			Key:             record.ID,
			SourceOperation: step.Input.SlotOperation,
		},
	} {
		checks = append(checks,
			namedCheck{
				name: charge.Kind + " cost holders",
				want: 1,
				fn: func() (int64, error) {
					return CountCostHolders(vr.ctx, tx, charge)
				},
			},
			namedCheck{
				name: charge.Kind + " cleanup holder",
				want: 1,
				fn: func() (int64, error) {
					return CountCostHolder(vr.ctx, tx, charge, CostHolder{
						Kind: "cleanup",
						ID:   step.OperationID + ":resource",
					})
				},
			},
		)
	}
	for _, check := range checks {
		count, err := check.fn()
		if err != nil {
			return currentMachine, fmt.Errorf("release responsibility proof (%s): %w", check.name, err)
		}
		if count != check.want {
			return currentMachine, fmt.Errorf("release responsibility proof (%s): got %d want %d", check.name, count, check.want)
		}
	}
	return currentMachine, nil
}
