package machine

import (
	"context"

	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/workflow"
)

// SupplyCleanupAuthority identifies the original collector participating in
// admission. Typed nil parents must return false rather than an empty identity.
type SupplyCleanupAuthority interface {
	// SupplyCleanupOperation returns the cleanup operation identity when the parent supplies cleanup authority.
	SupplyCleanupOperation() (string, bool)
}

// VMGuards borrows the shared per-VM lock domain.
type VMGuards struct {
	LifecycleLocks *workflow.KeyedLocks[string]
}

// VMExecution borrows the shared VM guards together with the workflow
// dispatcher that runs asynchronous resource steps under those guards.
type VMExecution struct {
	VMGuards

	Dispatcher *workflow.Dispatcher
}

// StopBackend covers stopping, disabling network access, and observing an instance.
type StopBackend interface {
	InstanceInspector

	// SetNetworkEnabled enables or disables the instance's external network path.
	SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error
	// Stop halts the identified instance and waits until it is confirmed down.
	Stop(ctx context.Context, resource loomtypes.Resource) error
}

// ProvisionBackend extends StopBackend with preparation, launch, boot, and guest-system init.
type ProvisionBackend interface {
	StopBackend

	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loomtypes.Config) error
	// Prepare prepares the candidate's private execution files before launch.
	Prepare(ctx context.Context, resource loomtypes.Resource) error
	// Launch starts the VMM process for the candidate generation.
	Launch(ctx context.Context, resource loomtypes.Resource, restore bool) error
	// Boot boots the prepared VM or resumes its restored state.
	Boot(ctx context.Context, resource loomtypes.Resource, restore bool) error
	// Agent performs System portal initialization for the booted instance.
	Agent(ctx context.Context, resource loomtypes.Resource, restore bool) error
}

// StopParentAuthority exposes only the frozen lifecycle identity and whether its
// command permits stopping an activated sandbox. Admission still verifies parent
// intent and the child link in the same transaction.
type StopParentAuthority interface {
	// StoppingOperation identifies the parent lifecycle and whether its action authorizes stopping a running sandbox.
	StoppingOperation() (operationID string, stopping bool)
}

// LifecycleParentAuthority exposes the original parent identity, without moving
// the business lifecycle input or its state transitions into machine.
type LifecycleParentAuthority interface {
	// LifecycleOperation returns the original lifecycle operation that owns the child intent.
	LifecycleOperation() string
}
