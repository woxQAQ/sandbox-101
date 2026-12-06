package machine

import (
	"github.com/woxQAQ/haven/internal/workflow"
)

// SupplyCleanupAuthority identifies the original collector participating in
// admission. Typed nil parents must return false rather than an empty identity.
type SupplyCleanupAuthority interface {
	// SupplyCleanupOperation returns the cleanup operation identity when the parent supplies cleanup authority.
	SupplyCleanupOperation() (operationID string, ok bool)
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
