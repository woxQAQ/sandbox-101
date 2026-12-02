package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/credentials"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

func (admission *WarmClaimAdmission) ReleaseDestination(_ context.Context, _ *sql.Tx, record ownership.SandboxRecord, _ machine.ResourceStep) (*machine.QuotaDestination, bool, error) {
	if admission == nil {
		return nil, false, nil
	}
	if admission.Role != "warm_release" {
		return nil, false, fmt.Errorf("%w: warm claim release role invalid", errs.ErrInvalid)
	}
	return &machine.QuotaDestination{
		OperationID: admission.ParentID,
		Kind:        "claim",
		ID:          record.ID,
		SnapshotID:  admission.Input.Pool.SnapshotID,
	}, true, nil
}

// WarmClaimRequest carries the prepared claim credentials and the concrete
// golden publication used to verify ready-pool selection and fallback custody.
type WarmClaimRequest struct {
	Principal authorization.Principal
	Key       string
	Admission ClaimAdmission
	Spec      supply.ProvisionSpec
	Restore   machine.SnapshotSource
}

// WarmClaimAdmission binds one resource admission to the frozen warm claim
// step that owns the pool custody and its release or fallback role.
type WarmClaimAdmission struct {
	ParentID string
	Role     string
	Input    WarmClaimInput
}

// TryAdmit borrows the caller's tenant request guard and selects a ready warm
// allocation atomically. A pool miss allows cloning the verified golden snapshot.
func (wc *WarmClaims) TryAdmit(ctx context.Context, request WarmClaimRequest) (operation.State, bool, error) {
	var empty operation.State
	wc.storeWriteMu.Lock()
	defer wc.storeWriteMu.Unlock()
	if err := wc.admissionGate.Check(); err != nil {
		return empty, false, err
	}
	tx, err := wc.store.Database.BeginTx(ctx, nil)
	if err != nil {
		return empty, false, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	selection, found, err := wc.verifyReadyPool(ctx, tx, request)
	if !found || err != nil {
		return empty, false, err
	}
	accepted, err := persistWarmClaim(ctx, tx, wc.store.Credentials, request, selection)
	if err != nil {
		return empty, false, err
	}
	if err = wc.fault("warm_claim_admission_before_commit"); err != nil {
		return empty, false, err
	}
	if err = tx.Commit(); err != nil {
		return empty, false, err
	}
	wc.warmQueue.Remove(selection.poolID)
	wc.registry.SetOperationSecrets(accepted.ID, request.Admission.Secrets)
	if err = wc.fault("warm_claim_admitted"); err != nil {
		return accepted, true, err
	}
	wc.dispatch(accepted.ID)
	return accepted, true, nil
}

// warmClaimSelection carries the verified ready-pool custody that TryAdmit
// freezes into the new claim step.
type warmClaimSelection struct {
	poolID   string
	selected supply.PoolReservation
	source   machine.ResourceStep
}

// verifyReadyPool checks the requested spec and restore publication against
// their current records, enforces the tenant claim quota and returns the
// ready-pool custody still owned by its original refill source. A false found
// result means no ready allocation exists and the caller falls back to the
// golden snapshot clone.
func (wc *WarmClaims) verifyReadyPool(ctx context.Context, tx *sql.Tx, request WarmClaimRequest) (warmClaimSelection, bool, error) {
	var selection warmClaimSelection
	tenantID := request.Principal.TenantID
	spec, restore := request.Spec, request.Restore
	if spec.TenantID != tenantID || spec.SnapshotID != restore.Snapshot.ID || restore.Snapshot.Manifest == nil || !spec.Config().Equal(restore.Snapshot.Manifest.Config) {
		return selection, false, fmt.Errorf("%w: warm claim spec differs from its source", errs.ErrConflict)
	}
	if err := PublishedSnapshot(restore).verify(ctx, tx, wc.proofs.Snapshots(), tenantID); err != nil {
		return selection, false, err
	}
	for _, refillID := range wc.warmQueue.Candidates(tenantID, spec.SnapshotID) {
		selected, source, err := supply.VerifyReadyWarm(ctx, wc.proofs, tx, refillID)
		if errors.Is(err, errs.ErrConflict) {
			// The member was selected or retired after it entered the ready
			// index; the next frozen candidate may still serve this claim.
			continue
		}
		if err != nil {
			return selection, false, err
		}
		if !reflect.DeepEqual(source.Input.Restore, &restore) {
			return selection, false, fmt.Errorf("%w: warm fallback source publication changed", errs.ErrConflict)
		}
		limits, err := authorization.LoadTenantLimits(ctx, tx, tenantID)
		if err != nil {
			return selection, false, err
		}
		usage, err := quota.TenantUsage(ctx, tx, tenantID)
		if err != nil {
			return selection, false, err
		}
		if usage.Slots >= limits.MaxSandboxes || usage.StorageMiB > limits.MaxStorageMiB {
			return selection, false, fmt.Errorf("%w: tenant claim quota exhausted", errs.ErrExhausted)
		}
		pooledSandbox, err := LoadSandbox(ctx, tx, selected.SandboxID, tenantID)
		if err != nil {
			return selection, false, err
		}
		if pooledSandbox.State != ownership.StateProvisioning || pooledSandbox.SourceOperation != source.OperationID || pooledSandbox.Instance != selected.Instance || pooledSandbox.SlotAssignment != nil {
			return selection, false, fmt.Errorf("%w: warm allocation current sandbox identity changed", errs.ErrManualRecovery)
		}
		return warmClaimSelection{
			poolID:   refillID,
			selected: selected,
			source:   source,
		}, true, nil
	}
	return selection, false, nil
}

// persistWarmClaim freezes the accepted claim, its activation and the pool
// custody transfer into the caller's transaction; the caller still owns the
// commit and the post-commit secret registration and dispatch.
func persistWarmClaim(ctx context.Context, tx *sql.Tx, credentialStore *credentials.Store, request WarmClaimRequest, selection warmClaimSelection) (operation.State, error) {
	var empty operation.State
	tenantID, key, admission := request.Principal.TenantID, request.Key, request.Admission
	spec, restore := request.Spec, request.Restore
	poolID, selected, source := selection.poolID, selection.selected, selection.source
	accepted := operation.State{
		ID:     operation.NewID("op-"),
		Key:    key,
		Status: operation.StatusPending,
		Result: operation.Result{
			SandboxID:     selected.SandboxID,
			VMID:          selected.VMID,
			SnapshotID:    selected.SnapshotID,
			ResourceReady: true,
		},
	}
	settings := admission.Settings
	settings.Generation = accepted.ID
	input := WarmClaimInput{
		RequestTenantID: tenantID,
		Command:         admission.Command,
		PoolID:          poolID,
		Pool:            selected,
		Source:          source,
		Settings:        settings,
		RestoreSource:   restore,
	}
	hash := operation.Digest(operation.Encode(input))
	birth := newSandboxBirth(spec, warmAttempt)
	activation := ActivationInput{
		Attempt:           warmAttempt,
		AllowFallback:     true,
		RequestTenantID:   tenantID,
		TenantID:          tenantID,
		SandboxID:         selected.SandboxID,
		ResourceOperation: source.OperationID,
		ResourceHash:      source.Hash,
		ExpectedInstance:  selected.Instance,
		Settings:          settings,
		ResetIdentity:     true,
	}
	frozen := operation.CommandRequest(admission.Command)
	operations := operation.NewInTx(tx)
	var err error
	if err = operations.RecordAdmission(ctx, operation.Admission{
		ID:         accepted.ID,
		ScopeKind:  operation.ScopeTenant,
		ScopeID:    tenantID,
		Key:        key,
		CallerRole: operation.CallerRole(request.Principal),
		Request:    frozen,
		Result:     accepted.Result,
	}); err != nil {
		return empty, err
	}
	// The pool custody is verified while it is still unclaimed; the anchor and
	// slot assignment below are the handoff that ends it.
	if err = supply.SelectWarm(ctx, tx, poolID, selected); err != nil {
		return empty, err
	}
	queries := dbgen.New(tx)
	if err = store.RequireOne(queries.InsertWarmClaimStep(ctx, dbgen.InsertWarmClaimStepParams{
		OperationID: accepted.ID,
		InputHash:   hash,
		Progress: operation.Encode(warmClaimAnchors{
			Refill: poolID,
			Source: source.OperationID,
		}),
		CandidateResourceID: selected.SandboxID,
		ExpectedInstance:    selected.Instance,
		SourceOperationID:   poolID,
	})); err != nil {
		return empty, err
	}

	if err = insertSettings(ctx, tx, selected.SandboxID, settings); err != nil {
		return empty, err
	}
	if err = insertFence(ctx, tx, selected.SandboxID, accepted.ID); err != nil {
		return empty, err
	}
	if err = insertActivationStep(ctx, tx, accepted.ID, selected.VMID, activation); err != nil {
		return empty, err
	}
	if err = store.RequireOne(dbgen.New(tx).AssignWarmSandbox(ctx, dbgen.AssignWarmSandboxParams{
		ID:                selected.SandboxID,
		Tenant:            tenantID,
		VmID:              selected.VMID,
		Instance:          selected.Instance,
		SourceOperationID: optionalID(source.OperationID),
		ClaimID:           optionalID(accepted.ID),
		SlotInputHash:     optionalID(hash),
		Image:             birth.Image,
		Vcpus:             int64(birth.Shape.VCPUs),
		MemoryMib:         birth.Shape.MemoryMiB,
		DiskMib:           birth.Shape.DiskMiB,
		CreationEpoch:     birth.Epoch,
		CreatedAt:         birth.CreatedAt.Format(time.RFC3339Nano),
	})); err != nil {
		return empty, err
	}
	if err = ensureSandboxCredential(ctx, credentialStore, tx, tenantID, selected.SandboxID); err != nil {
		return empty, err
	}
	if err = quota.ChargeWarmSlot(ctx, tx, tenantID, selected.SandboxID, source.Input.SlotOperation); err != nil {
		return empty, err
	}
	if err = machine.PinSnapshotSource(ctx, tx, machine.SourceLease{
		SnapshotID:  selected.SnapshotID,
		OperationID: accepted.ID,
		StepKey:     warmClaimStepKey,
	}); err != nil {
		return empty, err
	}
	return accepted, nil
}

func (admission *WarmClaimAdmission) ValidateProvisionTarget(ctx context.Context, tx *sql.Tx, slot ProvisionSlotClaim) (*machine.QuotaDestination, error) {
	record, source, holder := slot.Sandbox, slot.Source, slot.Holder
	claim, err := LoadWarmClaimInTx(ctx, tx, admission.ParentID)
	if err != nil {
		return nil, err
	}
	if claim.State.Phase != warmRetired || operation.IsTerminal(claim.Status) || record.State != "terminated" || holder != "claim:"+admission.ParentID || record.ID != claim.Input.Pool.SandboxID || !reflect.DeepEqual(source, claim.Input.RestoreSource) {
		return nil, fmt.Errorf("%w: fallback target differs from retired warm responsibility", errs.ErrConflict)
	}
	released, status, err := machine.LoadChildOperationInTx(ctx, tx, admission.ParentID, "warm_release")
	if err != nil {
		return nil, err
	}
	if status != "succeeded" {
		return nil, fmt.Errorf("%w: fallback warm cleanup incomplete", errs.ErrConflict)
	}
	receipt, err := machine.LoadResourceStepInTx(ctx, tx, released.ID)
	if err != nil {
		return nil, err
	}
	if receipt.Status != "succeeded" || receipt.State.Phase != "complete" || receipt.Input.SourceOperation != claim.Input.Source.OperationID || receipt.Input.SlotDestination == nil || receipt.Input.SlotDestination.Kind != "claim" || receipt.Input.SlotDestination.OperationID != admission.ParentID {
		return nil, fmt.Errorf("%w: fallback original warm retirement proof changed", errs.ErrManualRecovery)
	}
	return nil, nil
}

func (admission *WarmClaimAdmission) AdmitResource(ctx context.Context, tx *sql.Tx, request machine.ResourceAdmission) error {
	kind, candidate := request.Kind, request.Candidate
	step, err := LoadWarmClaimInTx(ctx, tx, admission.ParentID)
	if err != nil {
		return err
	}
	if operation.IsTerminal(step.Status) || !reflect.DeepEqual(step.Input, admission.Input) {
		return fmt.Errorf("%w: warm claim no longer owns resource admission", errs.ErrConflict)
	}
	fence, err := LifecycleFence(ctx, tx, step.Input.Pool.SandboxID)
	if err != nil {
		return err
	}
	if fence != step.OperationID {
		return fmt.Errorf("%w: warm claim was superseded", errs.ErrConflict)
	}
	switch admission.Role {
	case "warm_release":
		activation, err := LoadActivation(ctx, tx, admission.ParentID)
		if err != nil {
			return err
		}
		if kind != "release" || candidate != step.Input.Pool.VMID || step.State.Phase != warmFailed || activation.Status != "failed" || activation.Input.Attempt != warmAttempt || activation.Input.ResourceOperation != step.Input.Source.OperationID {
			return fmt.Errorf("%w: warm release lacks original failed attempt", errs.ErrConflict)
		}
	case "fallback":
		if kind != "clone" || step.State.Phase != warmRetired {
			return fmt.Errorf("%w: fallback has no completed warm retirement", errs.ErrConflict)
		}
	default:
		return fmt.Errorf("%w: unsupported warm claim resource role", errs.ErrInvalid)
	}
	return machine.RegisterChildOperation(ctx, tx, machine.ChildOperationParent{
		OperationID:      admission.ParentID,
		Role:             admission.Role,
		ExpectedInstance: step.Input.Pool.Instance,
	}, request)
}
