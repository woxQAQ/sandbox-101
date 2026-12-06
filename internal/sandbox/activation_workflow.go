package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/guest"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (a *Activations) inspectRuntime(resource loomtypes.Resource) (loomtypes.Observation, error) {
	observation, err := a.backend.Inspect(a.ctx, resource)
	if err != nil {
		return observation, errors.Join(errs.ErrUnknown, err)
	}
	return observation, nil
}

func (a *Activations) verifyRuntimeReady(source machine.ResourceStep) error {
	observation, err := a.inspectRuntime(source.Input.Resource)
	if err != nil {
		return err
	}
	if !observation.Alive || observation.Paused || !observation.Booted {
		return fmt.Errorf("%w: activation runtime readiness unconfirmed", errs.ErrUnknown)
	}
	return nil
}

func (a *Activations) ActivateVM(vmID, operationID string) error {
	return a.vmLifecycleLocks.With(vmID, func() error {
		return a.activate(vmID, operationID)
	})
}

// activate runs inside the VM lifecycle scope shared with physical provisioning.
func (a *Activations) activate(vmID, acceptedOperation string) (runErr error) {
	if a.store.ManualRecovery {
		return fmt.Errorf("%w: manual recovery mode cannot activate sandbox", errs.ErrManualRecovery)
	}
	step, err := LoadActivation(a.ctx, a.store.Database, acceptedOperation)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if workflow.IsTerminal(step.Status) {
		return nil
	}
	source, err := machine.LoadResourceStep(a.ctx, a.store.Database, step.Input.ResourceOperation)
	if err != nil {
		return err
	}
	if source.Candidate != vmID || source.Hash != step.Input.ResourceHash || source.State.Witness != step.Input.ExpectedInstance {
		return fmt.Errorf("activation lacks original resource witness")
	}
	defer func() {
		if runErr != nil && !errors.Is(runErr, errs.ErrInterrupted) && a.ctx.Err() == nil {
			unlock := a.sandboxConfigLocks.Lock(step.Input.SandboxID)
			defer unlock()
			runErr = errors.Join(runErr, a.blockActivationGuarded(step, source, runErr))
		}
	}()
	if err = a.checkActivation(step); err != nil {
		return err
	}
	if a.guest == nil {
		return fmt.Errorf("%w: guest activation effects unavailable", errs.ErrIncompatible)
	}
	if _, err = a.activationSecrets(step); err != nil {
		return err
	}
	resource := source.Input.Resource
	if err = a.verifyRuntimeReady(source); err != nil {
		return err
	}
	if err = a.backend.SetNetworkEnabled(a.ctx, resource, false); err != nil {
		return err
	}
	if step.Input.PreviousSettings != nil && step.Phase == activationAdmitted {
		if err = a.saveConfigurationIntent(&step); err != nil {
			return err
		}
	}
	if step.Phase == activationAdmitted || step.Phase == "configuration_saved" {
		if err = a.markActivation(&step, "off_intent"); err != nil {
			return err
		}
	}
	if step.Phase == "off_intent" {
		if err = a.backend.SetNetworkEnabled(a.ctx, resource, false); err != nil {
			return err
		}
		observation, err := a.inspectRuntime(resource)
		if err != nil {
			return err
		}
		if observation.Network || !observation.Alive {
			return fmt.Errorf("%w: activation network-off unconfirmed", errs.ErrUnknown)
		}
		if err = a.markActivation(&step, "off"); err != nil {
			return err
		}
	}
	if step.Phase == "off" {
		if err = a.markActivation(&step, "policy_intent"); err != nil {
			return err
		}
	}
	if step.Phase == "policy_intent" {
		var policy *loomtypes.NetworkPolicy
		if step.Input.Settings.Policy.Mode == "direct" {
			policy, err = machine.DirectNetworkPolicy(step.Input.Settings.Policy)
			if err != nil {
				return err
			}
		}
		if backend, ok := a.backend.(loomtypes.NetworkPolicyBackend); ok {
			if err = backend.InstallNetworkPolicy(a.ctx, resource, policy); err != nil {
				return err
			}
			if err = backend.VerifyNetworkPolicy(a.ctx, resource, policy); err != nil {
				return err
			}
		} else if policy != nil {
			return fmt.Errorf("%w: backend lacks direct policy effects", errs.ErrIncompatible)
		}
		if err = a.commitActivationPolicy(step, source, policy); err != nil {
			return err
		}
		if err = a.markActivation(&step, "policy"); err != nil {
			return err
		}
	}
	if err = a.bindActivation(step, source); err != nil {
		return err
	}
	// Admin activation is replayable only under the exact frozen configuration.
	// A newer admission replaces the fence while this RPC may be blocked.
	if step.Phase == "policy" || step.Phase == "activated" || step.Phase == "workload_ready" || step.Phase == "network_on" {
		if err = a.guest.Info(a.ctx, resource); err != nil {
			return err
		}
		if err = a.checkActivation(step); err != nil {
			return err
		}
		activation := guest.Activation{
			SandboxID:     step.Input.SandboxID,
			Hostname:      strings.ReplaceAll(step.Input.SandboxID, "_", "-"),
			ResetIdentity: step.Input.ResetIdentity,
			Env:           step.Input.Settings.GuestEnv(),
			Network:       step.Input.Settings.Policy.Mode,
			CAPEM:         a.caPEM,
		}
		if err = a.guest.Activate(a.ctx, resource, activation); err != nil {
			return err
		}
		if err = a.fault("activation_admin_effect"); err != nil {
			return err
		}
		if step.Phase == "policy" {
			if err = a.markActivation(&step, "activated"); err != nil {
				return err
			}
		}
		if err = a.guest.Info(a.ctx, resource); err != nil {
			return err
		}
		if step.Phase == "activated" {
			if err = a.markActivation(&step, "workload_ready"); err != nil {
				return err
			}
		}
	}
	unlock := a.sandboxConfigLocks.Lock(step.Input.SandboxID)
	defer unlock()
	if err = a.checkActivation(step); err != nil {
		return err
	}
	if err = a.verifyRuntimeReady(source); err != nil {
		return err
	}
	if step.Input.Settings.Policy.Mode == "direct" {
		policy, err := machine.DirectNetworkPolicy(step.Input.Settings.Policy)
		if err != nil {
			return err
		}
		backend, ok := a.backend.(loomtypes.NetworkPolicyBackend)
		if !ok {
			return fmt.Errorf("%w: backend lacks policy verification", errs.ErrIncompatible)
		}
		if err = backend.VerifyNetworkPolicy(a.ctx, resource, policy); err != nil {
			return err
		}
		if err = a.backend.SetNetworkEnabled(a.ctx, resource, true); err != nil {
			return err
		}
		observation, err := a.inspectRuntime(resource)
		if err != nil {
			return err
		}
		if !observation.Alive || !observation.Network {
			return fmt.Errorf("%w: direct network activation unconfirmed", errs.ErrUnknown)
		}
	}
	if step.Phase == "workload_ready" {
		if err = a.markActivation(&step, "network_on"); err != nil {
			return err
		}
	}
	return a.publishRunningSandbox(step)
}

func (a *Activations) checkActivation(step ActivationStep) error {
	_, err := store.WithReadTx(a.ctx, a.store.Database, func(tx *sql.Tx) (struct{}, error) {
		current, err := LoadActivation(a.ctx, tx, step.OperationID)
		if err != nil {
			return struct{}{}, err
		}
		if !reflect.DeepEqual(current, step) {
			return struct{}{}, fmt.Errorf("activation current intent changed")
		}
		_, _, err = verifyActivation(a.proofs, a.ctx, tx, step)
		return struct{}{}, err
	})
	return err
}

func (a *Activations) markActivation(step *ActivationStep, phase string) error {
	if err := store.WithWriteTx(a.ctx, a.store.Database, func(tx *sql.Tx) error {
		if _, _, err := verifyActivation(a.proofs, a.ctx, tx, *step); err != nil {
			return err
		}
		return transitionActivation(a.ctx, tx, *step, phase, "running")
	}); err != nil {
		return err
	}
	step.Phase = phase
	step.Status = "running"
	return a.fault("activation_" + phase)
}

func (a *Activations) commitActivationPolicy(step ActivationStep, source machine.ResourceStep, policy *loomtypes.NetworkPolicy) error {
	return store.WithWriteTx(a.ctx, a.store.Database, func(tx *sql.Tx) error {
		if _, _, err := verifyActivation(a.proofs, a.ctx, tx, step); err != nil {
			return err
		}
		policyRecord, lookup := machine.LoadPolicyWitness(a.ctx, tx, source.Candidate)
		previous, instance := policyRecord.OperationID, policyRecord.Instance
		if lookup == nil && previous != step.OperationID {
			if instance != source.State.Witness && policyRecord.PolicyHash.Valid {
				old, err := machine.LoadDirectRetirement(a.ctx, tx, previous)
				if err != nil {
					return err
				}
				known := false
				for _, ancestor := range source.Input.Ancestors {
					if ancestor.OperationID == old.Input.Source.OperationID && ancestor.InputHash == old.Input.Source.Hash && old.Input.Source.State.Witness == instance && old.Input.Source.Input.Resource.NetworkToken == source.Input.Resource.NetworkToken {
						known = true
						break
					}
				}
				if !known {
					return fmt.Errorf("network policy replacement lacks original stopped generation")
				}
			}
			if err := machine.CompleteDirectReplacement(a.ctx, tx, machine.DirectPolicyReplacement{
				PriorOperationID: previous,
				OperationID:      step.OperationID,
				VMID:             source.Candidate,
				Instance:         instance,
			}); err != nil {
				return err
			}
		} else if lookup != nil && !errors.Is(lookup, sql.ErrNoRows) {
			return lookup
		}
		if err := machine.ArmDirectRetirement(a.ctx, tx, step.OperationID, machine.DirectRetirementInput{
			Source:         source,
			ActivationHash: step.Hash,
			ActivationKey:  step.Key,
			Policy:         policy,
		}); err != nil {
			return err
		}
		return machine.RecordPolicyWitness(a.ctx, tx, machine.NetworkPolicyRecord{
			VMID:        source.Candidate,
			Instance:    source.State.Witness,
			OperationID: step.OperationID,
			PolicyHash:  machine.InstalledPolicyHash(policy),
		})
	})
}

func (a *Activations) publishRunningSandbox(step ActivationStep) error {
	if err := store.WithWriteTx(a.ctx, a.store.Database, func(tx *sql.Tx) error {
		current, err := LoadActivation(a.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, step) || step.Phase != "network_on" {
			return fmt.Errorf("sandbox completion lacks original activation proof")
		}
		source, record, err := verifyActivation(a.proofs, a.ctx, tx, step)
		if err != nil {
			return err
		}
		settings := step.Input.Settings
		settings.Instance = source.State.Witness
		settings.ActiveEpoch = a.epoch
		if settings.Deadline.IsZero() {
			settings.Deadline = time.Now().UTC().Add(time.Duration(settings.TTLSeconds) * time.Second)
		}
		record.State = "running"
		record.LastError = ""
		record.OperationID = ""
		if a.warmCustody != nil {
			if err = a.warmCustody.CompleteActivationInTx(a.ctx, tx, step); err != nil {
				return err
			}
		} else if step.Input.Attempt != "" {
			return fmt.Errorf("%w: warm activation lacks warm custody authority", errs.ErrManualRecovery)
		}
		if err = completeLifecycleOnActivation(a.ctx, tx, step); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).PublishRunningSandbox(a.ctx, dbgen.PublishRunningSandboxParams{
			Instance:          record.Instance,
			SourceOperationID: optionalID(record.SourceOperation),
			ID:                record.ID,
			Tenant:            record.TenantID,
		})); err != nil {
			return err
		}
		if err = replaceSettings(a.ctx, tx, record.ID, step.Input.Settings, settings); err != nil {
			return err
		}
		if err = deleteFence(a.ctx, tx, record.ID, step.OperationID); err != nil {
			return err
		}
		if err = transitionActivation(a.ctx, tx, step, "complete", "succeeded"); err != nil {
			return err
		}
		if err = a.fault("activation_completion_before_commit"); err != nil {
			return err
		}
		return a.finalizer.Apply(a.ctx, tx, workflow.Succeed(step.OperationID))
	}); err != nil {
		return err
	}
	return a.fault("activation_completed")
}

// Activation verifies historical resource custody and the current configuration
// fence in the caller's transaction before any activation progress is published.
func verifyActivation(proofs ResourceProofs, ctx context.Context, tx *sql.Tx, step ActivationStep) (machine.ResourceStep, SandboxRecord, error) {
	var record SandboxRecord
	source, err := machine.LoadResourceStep(ctx, tx, step.Input.ResourceOperation)
	if err != nil {
		return source, record, err
	}
	if source.Hash != step.Input.ResourceHash || source.Input.TenantID != step.Input.TenantID || source.Input.SandboxID != step.Input.SandboxID || source.Status != "succeeded" || source.State.Witness != step.Input.ExpectedInstance {
		return source, record, fmt.Errorf("activation original resource witness changed")
	}
	retiring, err := dbgen.New(tx).CountPendingCleanupResource(ctx, dbgen.CountPendingCleanupResourceParams{
		ResourceKind: "direct_policy",
		ResourceID:   source.Candidate,
	})
	if err != nil {
		return source, record, err
	}
	if retiring != 0 {
		return source, record, errs.ErrInterrupted
	}
	if err = proofs.VerifyGeneration(ctx, tx, source); err != nil {
		return source, record, err
	}
	record, err = LoadSandbox(ctx, tx, step.Input.SandboxID, step.Input.TenantID)
	if err != nil {
		return source, record, err
	}
	if record.SourceOperation != source.OperationID || record.VMID != source.Candidate || record.Instance != source.State.Witness || (record.State != StateProvisioning && record.State != "running") {
		return source, record, fmt.Errorf("activation sandbox ownership changed")
	}
	currentVM, err := machine.LoadVM(ctx, tx, source)
	if err != nil {
		return source, record, err
	}
	resource, current, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
	if owner != "" || current != source.State.Witness || resource.Deleting || !resource.Verified || !resource.AgentReady {
		return source, record, fmt.Errorf("activation current VM is not ready")
	}
	fence, err := LifecycleFence(ctx, tx, record.ID)
	if err != nil {
		return source, record, err
	}
	if fence != step.OperationID {
		return source, record, fmt.Errorf("%w: activation configuration was superseded", errs.ErrConflict)
	}
	settings, err := loadSettingsInTx(ctx, tx, record.ID)
	if err != nil {
		return source, record, err
	}
	expectedSettings := step.Input.Settings
	if step.Input.PreviousSettings != nil && step.Phase == activationAdmitted {
		expectedSettings = *step.Input.PreviousSettings
	}
	if !reflect.DeepEqual(settings, expectedSettings) || step.Input.Settings.Generation != step.OperationID {
		return source, record, fmt.Errorf("activation desired settings changed")
	}
	identity, err := workflow.NewRepositoryInTx(tx).LoadProjectionSource(ctx, step.OperationID)
	if err != nil {
		return source, record, err
	}
	if workflow.IsTerminal(identity.Status) || identity.ScopeKind != "tenant" || identity.ScopeID != step.Input.RequestTenantID {
		return source, record, fmt.Errorf("activation parent identity changed")
	}
	candidate, expected, err := workflow.NewRepositoryInTx(tx).StepTarget(ctx, step.OperationID, step.Key, step.Hash)
	if err != nil {
		return source, record, err
	}
	if candidate != source.Candidate || expected != source.State.Witness {
		return source, record, fmt.Errorf("activation candidate differs from resource")
	}
	return source, record, nil
}
