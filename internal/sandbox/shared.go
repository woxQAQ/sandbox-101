package sandbox

import (
	"context"

	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/workflow"
)

// stopBackend covers stopping, disabling network access, and observing an instance.
type stopBackend interface {
	machine.InstanceInspector

	// SetNetworkEnabled enables or disables the instance's external network path.
	SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error
	// Stop halts the identified instance and waits until it is confirmed down.
	Stop(ctx context.Context, resource loomtypes.Resource) error
}

// provisionBackend extends stopBackend with preparation, launch, boot, and guest-system init.
type provisionBackend interface {
	stopBackend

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

// stopParentAuthority exposes only the frozen lifecycle identity and whether its
// command permits stopping an activated sandbox.
type stopParentAuthority interface {
	// StoppingOperation identifies the parent lifecycle and whether its action authorizes stopping a running sandbox.
	StoppingOperation() (operationID string, stopping bool)
}

// lifecycleParentAuthority exposes the original parent lifecycle operation identity.
type lifecycleParentAuthority interface {
	// LifecycleOperation returns the original lifecycle operation that owns the child intent.
	LifecycleOperation() string
}

// ConnectionRevoker closes active data-plane connections when a sandbox's
// configuration or lifecycle state changes.
type ConnectionRevoker interface {
	// CloseSandboxConnections closes every tracked live data connection owned by sandboxID.
	CloseSandboxConnections(sandboxID string)
}

// Shared groups the cross-cutting execution guards, registries, and core
// collaborators reused across sandbox services instead of repeating them in
// every service's dependency struct.
type Shared struct {
	Runtime                *workflow.Runtime
	SandboxLifecycleLocks  *workflow.KeyedLocks[string]
	SandboxConfigLocks     *workflow.KeyedLocks[string]
	TenantIdempotencyLocks *workflow.IdempotencyLocks
	Connections            ConnectionRevoker
	AdmissionPolicy        *AdmissionPolicy
	DirectPolicies         *machine.DirectPolicies
	ChildOperations        *machine.ChildOperations
}
