package supply

import "fmt"

// WarmTarget is one node-configured warm pool target. Tenants do not register
// templates; the deployment names the published snapshots it keeps warm.
type WarmTarget struct {
	TenantID   string `json:"tenant_id" mapstructure:"tenant"`
	SnapshotID string `json:"snapshot_id" mapstructure:"snapshot"`
	Target     int    `json:"target" mapstructure:"target"`
}

// warmTarget resolves the configured pool target for one (tenant, snapshot) key.
func (s *Supply) warmTarget(tenantID, snapshot string) (WarmTarget, bool) {
	for _, target := range s.opts.WarmTargets {
		if target.TenantID == tenantID && target.SnapshotID == snapshot {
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
