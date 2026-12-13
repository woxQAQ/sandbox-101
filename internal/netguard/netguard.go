// Package netguard checks resolved destination addresses before dialing.
package netguard

import (
	"errors"
	"net/netip"
)

var ErrDenied = errors.New("destination denied")

// Policy permits public destinations by default. Private and CGNAT addresses
// require both AllowPrivate and an explicit match in AllowedCIDRs.
type Policy struct {
	AllowedCIDRs []netip.Prefix
	AllowPrivate bool
}

func prefixes(ss ...string) []netip.Prefix {
	ps := make([]netip.Prefix, len(ss))
	for i, s := range ss {
		ps[i] = netip.MustParsePrefix(s)
	}
	return ps
}

func contains(ps []netip.Prefix, ip netip.Addr) bool {
	for _, p := range ps {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

// Non-unicast, metadata, documentation, benchmarks and IPv6 transition formats
// cannot be exempted. In particular, NAT64 never gets interpreted as public v6.
var forbidden = prefixes(
	"0.0.0.0/8",
	"127.0.0.0/8",
	"169.254.0.0/16",
	"192.0.0.0/24",
	"192.0.2.0/24",
	"192.88.99.0/24",
	"198.18.0.0/15",
	"198.51.100.0/24",
	"203.0.113.0/24",
	"224.0.0.0/4",
	"240.0.0.0/4",
	"100.100.100.200/32",
	"168.63.129.16/32",
	"::/96",
	"::1/128",
	"64:ff9b::/96",
	"64:ff9b:1::/48",
	"100::/64",
	"2001::/23",
	"2001:db8::/32",
	"2002::/16",
	"3fff::/20",
	"fe80::/10",
	"ff00::/8",
)

var (
	internal = prefixes("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10", "fc00::/7")
	globalV6 = netip.MustParsePrefix("2000::/3")
)

func (p Policy) CheckIP(ip netip.Addr) error {
	if !ip.IsValid() || ip.Zone() != "" {
		return ErrDenied
	}
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || contains(forbidden, ip) {
		return ErrDenied
	}
	inCIDRs := contains(p.AllowedCIDRs, ip)
	if len(p.AllowedCIDRs) > 0 && !inCIDRs {
		return ErrDenied
	}
	if contains(internal, ip) {
		if p.AllowPrivate && inCIDRs {
			return nil
		}
		return ErrDenied
	}
	if ip.Is6() && !globalV6.Contains(ip) {
		return ErrDenied
	}
	return nil
}
