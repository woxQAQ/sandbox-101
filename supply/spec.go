package supply

import (
	"fmt"

	loomtypes "github.com/woxQAQ/haven/loom/types"
	"github.com/woxQAQ/haven/types"
)

// ProvisionSpec is the frozen provisioning identity of a supply workflow. A
// cold spec names the image and shape; a snapshot spec names the published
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
		return fmt.Errorf("supply spec requires tenant, image and a positive shape")
	}
	return nil
}

// WarmTarget is one node-configured warm pool target. Tenants do not register
// templates; the deployment names the published snapshots it keeps warm.
type WarmTarget struct {
	TenantID   string `json:"tenant_id" mapstructure:"tenant"`
	SnapshotID string `json:"snapshot_id" mapstructure:"snapshot"`
	Target     int    `json:"target" mapstructure:"target"`
}

// warmTarget resolves the configured pool target for one (tenant, snapshot) key.
func (s *Supply) warmTarget(tenant, snapshot string) (WarmTarget, bool) {
	for _, target := range s.opts.WarmTargets {
		if target.TenantID == tenant && target.SnapshotID == snapshot {
			return target, true
		}
	}
	return WarmTarget{}, false
}

// configuredWarmTargets is the reconcile view of node-configured pool targets.
func (s *Supply) configuredWarmTargets() []WarmTarget {
	return append([]WarmTarget(nil), s.opts.WarmTargets...)
}

// ValidateWarmTargets rejects ambiguous or out-of-range deployment targets.
func ValidateWarmTargets(targets []WarmTarget, maxWarm int) error {
	seen := map[string]bool{}
	for _, target := range targets {
		if target.TenantID == "" || target.SnapshotID == "" {
			return fmt.Errorf("warm target requires tenant and snapshot")
		}
		if target.Target < 1 || target.Target > maxWarm {
			return fmt.Errorf("warm target for %s/%s must be 1..%d", target.TenantID, target.SnapshotID, maxWarm)
		}
		key := refillPoolKey(target.TenantID, target.SnapshotID)
		if seen[key] {
			return fmt.Errorf("duplicate warm target for %s/%s", target.TenantID, target.SnapshotID)
		}
		seen[key] = true
	}
	return nil
}
