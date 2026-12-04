package sandbox

import (
	"sync/atomic"

	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
)

// Shared groups the cross-cutting execution guards, registries, and core
// collaborators reused across sandbox services instead of repeating them in
// every service's dependency struct.
type Shared struct {
	Runtime                *execution.Runtime
	TenantIdempotencyLocks *operation.IdempotencyLocks
	Registry               *ephemeral.Registry
	Finalizer              *operation.Finalizer
	CommandIdentity        *operation.RetryIdentity
	AdmissionPolicy        *AdmissionPolicy
	Availability           *atomic.Bool
	OperationMonitor       *operation.Monitor
	DirectPolicies         *machine.DirectPolicies
	ChildOperations        *machine.ChildOperations
}
