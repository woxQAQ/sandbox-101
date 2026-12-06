package types

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
)

// directDeniedCIDRs lists private, reserved, and link-local/metadata IPv4 ranges
// always denied by direct network policies even when an allowlist includes /0.
// No host-policy exemption mechanism is implemented.
var directDeniedCIDRs = []string{
	"0.0.0.0/8",
	"10.0.0.0/8",
	"100.64.0.0/10",
	"127.0.0.0/8",
	"169.254.0.0/16",
	"172.16.0.0/12",
	"192.0.0.0/24",
	"192.0.2.0/24",
	"192.88.99.0/24",
	"192.168.0.0/16",
	"198.18.0.0/15",
	"198.51.100.0/24",
	"203.0.113.0/24",
	"224.0.0.0/4",
	"240.0.0.0/4",
	"168.63.129.16/32",
}

// DirectDeniedCIDRs returns a copy of the IPv4 ranges always denied by direct network policies.
func DirectDeniedCIDRs() []string {
	return slices.Clone(directDeniedCIDRs)
}

// ValidateNetworkPolicy checks version, connection budget, and canonical IPv4 CIDR rules.
func ValidateNetworkPolicy(p *NetworkPolicy) error {
	if p == nil {
		return nil
	}
	if p.Version != 1 || p.MaxConnections < 1 || p.MaxConnections > 65535 {
		return errors.New("network policy requires version 1 and max_connections in 1..65535")
	}
	if len(p.AllowedHosts) != 0 {
		return errors.New("direct policy cannot enforce allowed_hosts; use proxy or an explicit IPv4 CIDR policy")
	}
	if len(p.AllowedCIDRs) > 256 {
		return errors.New("at most 256 direct IPv4 prefixes are supported")
	}
	seen := make(map[netip.Prefix]bool)
	for _, raw := range p.AllowedCIDRs {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil || !prefix.Addr().Is4() || prefix != prefix.Masked() || prefix.String() != raw {
			return fmt.Errorf("direct destination must be a canonical IPv4 CIDR: %q", raw)
		}
		if seen[prefix] {
			return fmt.Errorf("duplicate direct CIDR: %s", raw)
		}
		seen[prefix] = true
		for _, denied := range directDeniedCIDRs {
			d := netip.MustParsePrefix(denied)
			if prefix.Bits() >= d.Bits() && d.Contains(prefix.Addr()) {
				return fmt.Errorf("direct CIDR is private, reserved or metadata: %s", raw)
			}
		}
	}
	return nil
}
