package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// DirectBackend provides instance inspection and host network link control for direct egress policy retirement.
// Implementations that support direct mode also satisfy loomtypes.NetworkPolicyBackend.
type DirectBackend interface {
	InstanceInspector

	// SetNetworkEnabled sets the host network link state for the identified instance.
	SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error
}

// DirectPoliciesOptions configures optional test fault injection for DirectPolicies.
type DirectPoliciesOptions struct {
	Fault func(string) error
}

// DirectPolicies binds teardown to the original activation and instance. The
// effect caller retains its existing lifecycle/configuration guard; recovery
// acquires the same configuration guard as the original application runner.
type DirectPolicies struct {
	store              store.Handle
	sandboxConfigLocks *workflow.KeyedLocks[string]
	snapshots          SnapshotProofs
	backend            DirectBackend
	faultPoint         func(string) error
}

type DirectPoliciesDependencies struct {
	SandboxConfigLocks *workflow.KeyedLocks[string]
	Snapshots          SnapshotProofs
	Backend            DirectBackend
}

func NewDirectPolicies(state *store.State, dependencies DirectPoliciesDependencies, options DirectPoliciesOptions) *DirectPolicies {
	return &DirectPolicies{
		store:              state.Handle(),
		sandboxConfigLocks: dependencies.SandboxConfigLocks,
		snapshots:          dependencies.Snapshots,
		backend:            dependencies.Backend,
		faultPoint:         options.Fault,
	}
}

func (dp *DirectPolicies) fault(point string) error {
	if dp.faultPoint != nil {
		return dp.faultPoint(point)
	}
	return nil
}

// PendingRetirement reports whether this operation has a direct policy cleanup
// ready to run independently of its original workflow.
func (dp *DirectPolicies) PendingRetirement(ctx context.Context, operationID string) (bool, error) {
	step, err := dp.pendingRetirement(ctx, operationID)
	return step != nil, err
}

func (dp *DirectPolicies) pendingRetirement(ctx context.Context, operationID string) (*DirectRetirementStep, error) {
	step, err := LoadDirectRetirement(ctx, dp.store.Database, operationID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if workflow.IsTerminal(step.Status) || step.State.Phase != "pending" {
		return nil, nil
	}
	return &step, nil
}

// ResumePendingRetirement retries the operation's pending direct policy retirement.
// It returns true when it attempts recovery, including when the attempt fails.
// A (false, nil) result lets the caller continue the operation's workflow.
func (dp *DirectPolicies) ResumePendingRetirement(ctx context.Context, operationID string) (bool, error) {
	if dp.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume direct retirement", errs.ErrManualRecovery)
	}
	step, err := dp.pendingRetirement(ctx, operationID)
	if step == nil {
		return false, err
	}
	unlock := dp.sandboxConfigLocks.Lock(step.Input.Source.Input.SandboxID)
	defer unlock()
	return true, dp.retireDirect(ctx, operationID)
}
