package sandbox

import (
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/workflow"
)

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
