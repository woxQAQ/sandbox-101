package sandbox

import (
	"fmt"

	"github.com/woxQAQ/haven/internal/loom/erofs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// ProvisionSpec is the frozen provisioning identity of an allocation workflow.
// A cold spec names the image and shape; a snapshot spec names the published
// snapshot whose manifest fixes both, and the snapshot id is then the warm key.
type ProvisionSpec struct {
	TenantID   string      `json:"tenant_id"`
	Image      string      `json:"image"`
	Shape      types.Shape `json:"shape"`
	SnapshotID string      `json:"snapshot_id,omitempty"`
	Warmup     string      `json:"warmup,omitempty"`
}

// Config returns the VM configuration the spec freezes for provisioning.
func (spec ProvisionSpec) Config() loomtypes.Config {
	return loomtypes.Config{
		Image: spec.Image,
		Shape: spec.Shape,
	}
}

// ValidateConfig reports whether the spec names a complete image and shape.
func (spec ProvisionSpec) ValidateConfig() error {
	if spec.TenantID == "" || spec.Image == "" || spec.Shape.VCPUs < 1 || spec.Shape.MemoryMiB < 1 || spec.Shape.DiskMiB < 1 {
		return fmt.Errorf("provision spec requires tenant, image and a positive shape")
	}
	return nil
}

// BareTarget admits an undelivered allocation for build/refill. It cannot carry
// activation credentials, reuse a delivered sandbox, or choose an existing slot.
type BareTarget struct {
	NewSandboxID string
	Budget       *tenant.SlotBudget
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
	Image            erofs.ImageManifest
}
