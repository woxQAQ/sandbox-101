package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"time"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
)

// configurationRequest freezes the original command and caller role before
// preparing its replacement settings inside the admission transaction.
type configurationRequest struct {
	Command    operation.Intent
	CallerRole string
}

func (sb *Sandboxes) AdmitConfigure(ctx context.Context, principal authorization.Principal, key string, command operation.Intent) (operation.State, error) {
	var empty operation.State
	if principal.TenantID == "" || principal.SandboxID != "" || command.Action != "configure" || command.SandboxID == "" || key == "" || len(key) > 256 {
		return empty, fmt.Errorf("%w: configure requires tenant authority, sandbox and key", errs.ErrInvalid)
	}
	releaseKey := sb.tenantIdempotencyLocks.Lock(principal.TenantID, key)
	defer releaseKey()
	if accepted, found, err := sb.resumeIfAccepted(ctx, principal, key, command); found || err != nil {
		return accepted, err
	}
	secrets, err := sb.admissionPolicy.ResolveSecrets(principal, command)
	if err != nil {
		return empty, err
	}
	unlock := sb.sandboxConfigLocks.Lock(command.SandboxID)
	defer unlock()
	accepted, resource, paused, admissionErr := sb.admitConfiguration(ctx, principal, key, configurationRequest{
		Command:    command,
		CallerRole: operation.CallerRole(principal),
	})
	if accepted.ID == "" || resource.VMID == "" {
		return accepted, admissionErr
	}
	if paused {
		sb.registry.SetSandboxSecrets(command.SandboxID, secrets)
		return accepted, admissionErr
	}
	sb.registry.CloseSandboxConnections(command.SandboxID)
	// Durable revocation precedes any external call. Safety teardown has its own
	// bounded context, independent of the submitting connection's cancellation.
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = errors.Join(admissionErr, sb.backend.SetNetworkEnabled(cleanupCtx, resource, false), sb.activations.RevokeEgressBinding(command.SandboxID))
	if err != nil {
		step, lookup := LoadActivation(cleanupCtx, sb.store.Database, accepted.ID)
		if lookup == nil {
			source, sourceErr := machine.LoadResourceStep(cleanupCtx, sb.store.Database, step.Input.ResourceOperation)
			if sourceErr == nil && source.Hash == step.Input.ResourceHash {
				err = errors.Join(err, sb.activations.blockActivationGuarded(step, source, err))
			} else {
				err = errors.Join(err, sourceErr)
			}
		} else {
			err = errors.Join(err, lookup)
		}
		if current, lookup := sb.operationMonitor.GetForTenant(cleanupCtx, principal.TenantID, accepted.ID); lookup == nil {
			accepted = current
		}
		return accepted, err
	}
	sb.registry.SetOperationSecrets(accepted.ID, secrets)
	if err = sb.fault("configure_admitted"); err != nil {
		return accepted, err
	}
	sb.dispatch(accepted.ID)
	return accepted, nil
}

func (sb *Sandboxes) admitConfiguration(ctx context.Context, principal authorization.Principal, key string, request configurationRequest) (operation.State, loomtypes.Resource, bool, error) {
	command := request.Command
	var empty operation.State
	var noResource loomtypes.Resource
	sb.storeWriteMu.Lock()
	defer sb.storeWriteMu.Unlock()
	if err := sb.checkConfigurationOpen(); err != nil {
		return empty, noResource, false, err
	}
	tx, err := sb.store.Database.BeginTx(ctx, nil)
	if err != nil {
		return empty, noResource, false, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := ownedRecord(ctx, tx, principal, command.SandboxID)
	if err != nil {
		return empty, noResource, false, err
	}
	if current.State != "running" && current.State != "paused" {
		return empty, noResource, false, fmt.Errorf("%w: sandbox cannot configure in current state", errs.ErrConflict)
	}

	priorFence, fenceErr := LifecycleFence(ctx, tx, current.ID)
	if fenceErr == nil {
		if lifecycle, lookup := LoadLifecycleStep(ctx, tx, priorFence); lookup == nil && !operation.IsTerminal(lifecycle.Status) {
			return empty, noResource, false, fmt.Errorf("%w: sandbox lifecycle is in progress", errs.ErrConflict)
		} else if lookup != nil && !errors.Is(lookup, sql.ErrNoRows) {
			return empty, noResource, false, lookup
		}
	} else if !errors.Is(fenceErr, sql.ErrNoRows) {
		return empty, noResource, false, fenceErr
	}
	old, err := loadSettingsInTx(ctx, tx, current.ID)
	if err != nil {
		return empty, noResource, false, err
	}
	if command.ObservedGeneration != "" && command.ObservedGeneration != old.Generation {
		return empty, noResource, false, fmt.Errorf("%w: observed configuration was superseded", errs.ErrConflict)
	}
	desired := command
	if desired.Policy.Mode == "" {
		desired.Policy = old.Policy
	}
	desired.TTLSeconds = old.TTLSeconds
	desired.OnExpire = old.OnExpire
	desired.AutoRenew = old.AutoRenew
	prepared, err := sb.admissionPolicy.PrepareCommand(principal, desired)
	if err != nil {
		return empty, noResource, false, err
	}
	prepared.Settings.Deadline = old.Deadline
	prepared.Settings.PausedUntil = old.PausedUntil
	var source machine.ResourceStep
	if current.State == "paused" {
		source, err = machine.LoadResourceStepInTx(ctx, tx, current.SourceOperation)
	} else {
		// A capture can own a running VM across daemon restart. Rebinding must
		// wait for that original owner before installing a configuration fence.
		source, err = machine.LoadReadyInstance(ctx, tx, current.SourceOperation, current.Instance)
	}
	if err != nil {
		return empty, noResource, false, err
	}
	resource := source.Input.Resource
	if current.State != "paused" {
		if sb.guest == nil {
			return empty, noResource, false, fmt.Errorf("%w: guest activation effects unavailable", errs.ErrIncompatible)
		}
		if source.Input.TenantID != current.TenantID || source.Input.SandboxID != current.ID || source.Candidate != current.VMID {
			return empty, noResource, false, fmt.Errorf("%w: configuration lacks original resource delivery witness", errs.ErrConflict)
		}
	}
	frozen := operation.CommandRequest(operation.SanitizedCommand(command))
	operations := operation.NewInTx(tx)
	if existing, found, err := operations.FindByIdempotencyKey(ctx, operation.Scope{
		Kind: "tenant",
		ID:   principal.TenantID,
	}, key, frozen); found || err != nil {
		if err == nil {
			err = operations.MatchCallerRole(ctx, existing.ID, operation.CallerRole(principal))
		}
		return existing, noResource, false, err
	}
	accepted := operation.State{
		ID:     operation.NewID("op-"),
		Key:    key,
		Status: "pending",
		Result: operation.Result{
			SandboxID:     current.ID,
			VMID:          current.VMID,
			ResourceReady: true,
		},
	}
	prepared.Settings.Generation = accepted.ID
	input := ActivationInput{
		RequestTenantID:   principal.TenantID,
		TenantID:          current.TenantID,
		SandboxID:         current.ID,
		ResourceOperation: source.OperationID,
		ResourceHash:      source.Hash,
		ExpectedInstance:  current.Instance,
		Settings:          prepared.Settings,
		ResetIdentity:     false,
	}
	if current.State != "paused" {
		input.PreviousSettings = &old
	}
	if err = operations.RecordAdmission(ctx, operation.Admission{
		ID:         accepted.ID,
		ScopeKind:  "tenant",
		ScopeID:    principal.TenantID,
		Key:        key,
		CallerRole: request.CallerRole,
		Request:    frozen,
		Result:     accepted.Result,
	}); err != nil {
		return empty, noResource, false, err
	}
	if err = upsertFence(ctx, tx, current.ID, accepted.ID); err != nil {
		return empty, noResource, false, err
	}
	paused := current.State == "paused"
	if paused {
		if err = replaceSettings(ctx, tx, current.ID, old, prepared.Settings); err != nil {
			return empty, noResource, false, err
		}
		payload := operation.Encode(input)
		if err = operation.InsertPhaseStep(ctx, tx, operation.PhaseIntent{
			OperationID:         accepted.ID,
			StepKey:             "configuration",
			Action:              "configure_paused",
			Input:               payload,
			CandidateResourceID: current.ID,
			ExpectedInstance:    current.Instance,
			Status:              "succeeded",
			Phase:               "complete",
		}); err != nil {
			return empty, noResource, false, err
		}
		if err = deleteFence(ctx, tx, current.ID, accepted.ID); err != nil {
			return empty, noResource, false, err
		}
		accepted.Status = "succeeded"
	} else {
		if err = insertActivationStep(ctx, tx, accepted.ID, current.VMID, input); err != nil {
			return empty, noResource, false, err
		}
	}
	if err = sb.fault("configure_admission_before_commit"); err != nil {
		return empty, noResource, false, err
	}
	if paused {
		if err = sb.finalizer.Apply(ctx, tx, operation.Succeed(accepted.ID)); err != nil {
			return empty, noResource, false, err
		}
	}
	if err = tx.Commit(); err != nil {
		return empty, noResource, false, err
	}
	return accepted, resource, paused, nil
}

// saveConfigurationIntent separates accepted revocation from publication of new
// settings, so a rejected settings write leaves the durable fence and old policy.
func (a *Activations) saveConfigurationIntent(step *ActivationStep) error {
	unlock := a.sandboxConfigLocks.Lock(step.Input.SandboxID)
	defer unlock()
	a.storeWriteMu.Lock()
	defer a.storeWriteMu.Unlock()
	tx, err := a.store.Database.BeginTx(a.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadActivation(a.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, *step) || step.Phase != "admitted" || step.Input.PreviousSettings == nil {
		return fmt.Errorf("configuration accepted revocation intent changed")
	}
	if _, _, err = verifyActivation(a.proofs, a.ctx, tx, *step); err != nil {
		return err
	}
	if err = replaceSettings(a.ctx, tx, step.Input.SandboxID, *step.Input.PreviousSettings, step.Input.Settings); err != nil {
		return err
	}
	if err = transitionActivation(a.ctx, tx, *step, "configuration_saved", "running"); err != nil {
		return err
	}
	if err = a.fault("configure_settings_before_commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	step.Phase = "configuration_saved"
	step.Status = "running"
	return nil
}
