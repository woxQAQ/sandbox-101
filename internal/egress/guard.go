package egress

import (
	"context"
	"net"
	"net/netip"
)

// DialGuardConfig supplies the DNS resolver, direct-IP dialer, and testing
// loopback override used by ResolveAndDialVerified.
type DialGuardConfig struct {
	Resolver                HostResolver
	Dialer                  UpstreamDialer
	AllowLoopbackForTesting bool
}

// NormalizeExactHost removes an optional single trailing dot, normalizes to
// lowercase ASCII, validates exact hostname syntax via types.ValidateExactHost,
// and rejects wildcards and bare IP literals.
func NormalizeExactHost(host string) (string, error) {
	panic("unimplemented")
}

// IsForbiddenDestinationIP unmaps IPv4-mapped IPv6 addresses and reports
// whether addr targets loopback, unspecified, RFC1918 private, CGNAT,
// link-local / cloud metadata (169.254/16, fe80::/10), IPv6 ULA, multicast,
// broadcast, or reserved test ranges.
func IsForbiddenDestinationIP(addr netip.Addr, allowLoopbackForTesting bool) bool {
	panic("unimplemented")
}

// ResolveAndDialVerified resolves host via cfg.Resolver, verifies every
// returned IP with IsForbiddenDestinationIP, and dials the verified IP literal
// directly through cfg.Dialer to prevent DNS Rebinding TOCTOU attacks.
func ResolveAndDialVerified(ctx context.Context, cfg DialGuardConfig, host string, port uint16) (net.Conn, netip.Addr, error) {
	panic("unimplemented")
}
