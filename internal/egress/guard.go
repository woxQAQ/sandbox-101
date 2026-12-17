package egress

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strings"

	"github.com/woxQAQ/silo/types"
)

// DialGuardConfig supplies the DNS resolver, direct-IP dialer, and testing
// loopback override used by ResolveAndDialVerified.
type DialGuardConfig struct {
	Resolver                HostResolver
	Dialer                  UpstreamDialer
	AllowLoopbackForTesting bool
	// BeforeDial runs once after the entire answer passes validation. An
	// audit failure here prevents every connection attempt for the request.
	BeforeDial func() error
}

// NormalizeExactHost accepts one optional root dot and ASCII case folding.
func NormalizeExactHost(host string) (string, error) {
	// Unicode case folding can turn non-ASCII input into an allowed host.
	for _, r := range host {
		if r > 127 {
			return "", errors.New("non-ASCII destination host")
		}
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if err := types.ValidateExactHost(host); err != nil {
		return "", err
	}
	return host, nil
}

// IsGlobalUnicast includes special-use networks. Restrict IPv6 to allocated
// global unicast space, excluding protocol assignments, tunnels and test nets.
var globalIPv6 = netip.MustParsePrefix("2000::/3")

var restrictedNetworks = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("168.63.129.16/32"), // Azure platform virtual IP
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.31.196.0/24"),
	netip.MustParsePrefix("192.52.193.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.175.48.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("2620:4f:8000::/48"),
	netip.MustParsePrefix("3ffe::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

// IsForbiddenDestinationIP applies the same IP policy to native and mapped
// IPv4 answers. A zone identifier is never valid for a public destination.
func IsForbiddenDestinationIP(addr netip.Addr, allowLoopbackForTesting bool) bool {
	if addr.Zone() != "" {
		return true
	}
	addr = addr.Unmap()
	if addr.IsLoopback() {
		return !allowLoopbackForTesting
	}
	if !addr.IsGlobalUnicast() || addr.IsPrivate() || (addr.Is6() && !globalIPv6.Contains(addr)) {
		return true
	}
	for _, network := range restrictedNetworks {
		if network.Contains(addr) {
			return true
		}
	}
	return false
}

var upstreamResolver = &net.Resolver{
	PreferGo:     true,
	StrictErrors: true,
}

// ResolveAndDialVerified pins all TCP attempts to a single verified DNS answer.
func ResolveAndDialVerified(ctx context.Context, cfg DialGuardConfig, host string, port uint16) (net.Conn, netip.Addr, error) {
	host, err := NormalizeExactHost(host)
	if err != nil || port == 0 {
		return nil, netip.Addr{}, errors.New("invalid upstream destination")
	}
	if cfg.Resolver == nil {
		cfg.Resolver = upstreamResolver
	}
	if cfg.Dialer == nil {
		cfg.Dialer = &net.Dialer{
			Timeout: DefaultDialTimeout,
		}
	}
	answers, err := cfg.Resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	if len(answers) == 0 {
		return nil, netip.Addr{}, errors.New("empty DNS answer")
	}
	verified := slices.Clone(answers)
	for i, addr := range verified {
		if IsForbiddenDestinationIP(addr, cfg.AllowLoopbackForTesting) {
			return nil, netip.Addr{}, errors.New("forbidden upstream address")
		}
		verified[i] = addr.Unmap()
	}
	if err := ctx.Err(); err != nil {
		return nil, netip.Addr{}, err
	}
	if cfg.BeforeDial != nil {
		if err := cfg.BeforeDial(); err != nil {
			return nil, netip.Addr{}, err
		}
	}
	for _, addr := range verified {
		if err := ctx.Err(); err != nil {
			return nil, netip.Addr{}, err
		}
		var conn net.Conn
		conn, err = cfg.Dialer.DialContext(ctx, "tcp", netip.AddrPortFrom(addr, port).String())
		if err == nil {
			return conn, addr, nil
		}
	}
	return nil, netip.Addr{}, err
}
