package dataplane

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func (p *Plane) verifyDirectNetwork(ctx context.Context, view types.Sandbox, settings sandbox.Settings, source machine.ResourceStep) error {
	expected, err := machine.DirectNetworkPolicy(settings.Policy)
	if err != nil {
		return err
	}
	policyRecord, err := machine.LoadPolicyWitness(ctx, p.store.Database, view.VMID)
	if err != nil {
		return err
	}
	instance, operationID := policyRecord.Instance, policyRecord.OperationID
	if instance != view.Instance || operationID != settings.Generation || policyRecord.PolicyHash != machine.InstalledPolicyHash(expected) {
		return fmt.Errorf("%w: direct admission lacks exact configuration policy witness", errs.ErrManualRecovery)
	}
	activation, err := sandbox.LoadActivation(ctx, p.store.Database, operationID)
	if err != nil {
		return err
	}
	if activation.Status != "succeeded" || activation.Phase != "complete" || activation.Input.ResourceHash != source.Hash || activation.Input.ExpectedInstance != view.Instance {
		return fmt.Errorf("%w: direct admission original activation witness changed", errs.ErrManualRecovery)
	}
	backend, ok := p.opts.Backend.(loomtypes.NetworkPolicyBackend)
	if !ok {
		return fmt.Errorf("%w: direct policy effects unavailable", errs.ErrIncompatible)
	}
	return backend.VerifyNetworkPolicy(ctx, source.Input.Resource, expected)
}

// repairDataNetwork submits the saved configuration with an observed generation.
// A stale verification cannot revoke or overwrite a newer admitted policy.
func (p *Plane) repairDataNetwork(view types.Sandbox, settings sandbox.Settings) error {
	env := map[string]types.EnvVar{}
	for name, value := range settings.Env {
		env[name] = types.EnvVar{
			Value: value,
		}
	}
	if len(settings.Secrets) > 0 && settings.CredentialsVersion == "" {
		return fmt.Errorf("%w: host credentials require explicit resupply", errs.ErrConflict)
	}
	for name, descriptor := range settings.Secrets {
		guest := false
		injection := descriptor
		injection.Hosts = append([]string(nil), descriptor.Hosts...)
		env[name] = types.EnvVar{
			Guest:  &guest,
			Inject: &injection,
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	accepted, err := p.sandboxes.AdmitConfigure(ctx, auth.Principal{
		TenantID: view.TenantID,
	}, "network-revalidate:"+p.epoch+":"+view.ID+":"+settings.Generation, workflow.Intent{
		Action:             "configure",
		SandboxID:          view.ID,
		ObservedGeneration: settings.Generation,
		Env:                env,
		Policy:             settings.Policy,
		CredentialsVersion: settings.CredentialsVersion,
	})
	if err != nil {
		return err
	}
	if accepted.ID == "" {
		return fmt.Errorf("network revalidation lacks accepted intent")
	}
	return nil
}

func (p *Plane) rejectNetwork(view types.Sandbox, settings sandbox.Settings, cause error) error {
	return errors.Join(cause, p.repairDataNetwork(view, settings))
}
