package supply

import (
	"context"

	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/quota"
)

// BareTarget admits an undelivered allocation for build/refill. It cannot carry
// activation credentials, reuse a delivered sandbox, or choose an existing slot.
type BareTarget struct {
	NewSandboxID string
	Budget       *quota.SlotBudget
	Parent       machine.ResourceParent
	// PublishedSnapshot requires a tenant-visible source for refill clones.
	PublishedSnapshot *machine.SnapshotSource
}

// ProvisionRequest carries the resource spec and preflight image shared by allocations.
type ProvisionRequest struct {
	TenantID         string
	Key              string
	OperationRequest workflow.Request
	Spec             ProvisionSpec
	Image            host.ImageManifest
}

// BareProvisioner retains the shared admission transaction and VM guard domain.
// Supply owns its frozen spec; the resource coordinator owns child execution.
type BareProvisioner struct {
	// AdmitBare admits the provision request for the parent's supply target.
	AdmitBare func(ctx context.Context, request ProvisionRequest, target BareTarget) (workflow.State, error)
	// Resume advances an already admitted provision operation.
	Resume func(operationID string) error
}
