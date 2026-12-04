package sandbox

import (
	"github.com/woxQAQ/haven/internal/ephemeral"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/workflow"
)

// Shared groups the cross-cutting execution guards, registries, and core
// collaborators reused across sandbox services instead of repeating them in
// every service's dependency struct.
type Shared struct {
	Runtime                *workflow.Runtime
	SandboxLifecycleLocks  *workflow.KeyedLocks[string]
	SandboxConfigLocks     *workflow.KeyedLocks[string]
	TenantIdempotencyLocks *workflow.IdempotencyLocks
	Registry               *ephemeral.Registry
	AdmissionPolicy        *AdmissionPolicy
	DirectPolicies         *machine.DirectPolicies
	ChildOperations        *machine.ChildOperations
}
