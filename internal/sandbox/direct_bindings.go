package sandbox

import (
	"context"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/guest"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// DirectBindings checks sandbox configuration and frozen activation authority
// before binding a caller to the machine's original network policy.
type DirectBindings struct {
	database       store.TransactionalDB
	directPolicies *machine.DirectPolicies
}

func NewDirectBindings(database store.TransactionalDB, directPolicies *machine.DirectPolicies) *DirectBindings {
	return &DirectBindings{
		database:       database,
		directPolicies: directPolicies,
	}
}

// BindVerifiedDirect verifies the policy already installed by the activation step.
// The returned cleanup retains that exact step and instance across retries.
func (db *DirectBindings) BindVerifiedDirect(ctx context.Context, binding egress.Binding, policy types.Policy) (func() error, error) {
	expected, err := machine.DirectNetworkPolicy(policy)
	if err != nil {
		return nil, err
	}

	record, err := LoadSandbox(ctx, db.database, binding.SandboxID, binding.TenantID)
	if err != nil {
		return nil, err
	}
	policyRecord, err := machine.LoadPolicyWitness(ctx, db.database, record.VMID)
	if err != nil {
		return nil, err
	}
	operationID, instance := policyRecord.OperationID, policyRecord.Instance
	step, err := machine.LoadDirectRetirement(ctx, db.database, operationID)
	if err != nil {
		return nil, err
	}
	source := step.Input.Source
	if workflow.IsTerminal(step.Status) || step.State.Phase != "armed" || record.SourceOperation != source.OperationID || record.Instance != instance || instance != source.State.Witness || binding.VSockPath != guest.Socket(source.Input.Resource) || policyRecord.PolicyHash != machine.InstalledPolicyHash(expected) || !reflect.DeepEqual(expected, step.Input.Policy) {
		return nil, fmt.Errorf("%w: direct binding differs from original activation instance", errs.ErrConflict)
	}
	settings, err := LoadSettings(ctx, db.database, record.ID)
	if err != nil {
		return nil, err
	}
	if len(settings.Secrets) != 0 || settings.Generation != operationID {
		return nil, fmt.Errorf("%w: direct binding configuration changed", errs.ErrConflict)
	}
	activation, err := LoadActivation(ctx, db.database, operationID)
	if err != nil {
		return nil, err
	}
	if activation.Hash != step.Input.ActivationHash || activation.Key != step.Input.ActivationKey {
		return nil, fmt.Errorf("%w: direct activation witness changed", errs.ErrManualRecovery)
	}
	return db.directPolicies.Bind(ctx, step, expected)
}
