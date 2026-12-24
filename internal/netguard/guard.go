// Package netguard enforces post-DNS IP classification and direct verified-IP
// dialing for outbound host network paths (internal/storage and internal/egress).
// It holds zero persistent state and depends only on the Go standard library.
package netguard

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"time"
)

// DefaultDialTimeout bounds each verified-IP TCP connection attempt when no
// custom Dialer is configured.
const DefaultDialTimeout = 10 * time.Second

var (
	ErrInvalidDestination = errors.New("invalid upstream destination")
	ErrForbiddenAddress   = errors.New("forbidden upstream address")
	ErrResolveFailed      = errors.New("upstream DNS resolution failed")
	ErrDialFailed         = errors.New("upstream dial failed")
)

// Resolver resolves hostnames to IP addresses prior to IP guard evaluation.
type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// Dialer opens TCP connections directly to validated IP:port endpoints without
// re-resolving hostnames.
type Dialer interface {
	DialContext(ctx context.Context, network, addr string) (net.Conn, error)
}

// Policy defines caller-authorized private network exceptions. Permanently
// forbidden ranges (metadata, link-local, special-use, multicast, unspecified,
// and zoned addresses) can never be overridden by Policy.
type Policy struct {
	AllowedPrivateCIDRs []netip.Prefix
}

// Guard resolves a destination once, validates every returned IP address, runs
// an optional BeforeDial hook after full validation, and dials only the
// verified addresses in order.
type Guard struct {
	Resolver   Resolver
	Dialer     Dialer
	Policy     Policy
	BeforeDial func() error
}

var defaultResolver = &net.Resolver{
	PreferGo:     true,
	StrictErrors: true,
}

// IsGlobalUnicast includes special-use networks. Restrict IPv6 to allocated
// global unicast space, excluding protocol assignments, tunnels, and test nets.
var globalIPv6 = netip.MustParsePrefix("2000::/3")

// Permanently forbidden ranges that no Policy allowlist may ever override.
var forbiddenNetworks = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("168.63.129.16/32"),  // Azure platform virtual IP
	netip.MustParsePrefix("fd00:ec2::254/128"), // AWS EC2 IPv6 metadata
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

// DialContext resolves address once, rejects the entire answer if any IP is
// forbidden or unauthorized, runs BeforeDial once after validation succeeds,
// and attempts verified IP:port targets without re-resolving DNS.
func (g Guard) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := parseTarget(network, address)
	if err != nil {
		return nil, err
	}
	resolver := g.Resolver
	if resolver == nil {
		resolver = defaultResolver
	}
	dialer := g.Dialer
	if dialer == nil {
		dialer = &net.Dialer{
			Timeout: DefaultDialTimeout,
		}
	}
	answers, err := resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrResolveFailed, err)
	}
	if len(answers) == 0 {
		return nil, ErrResolveFailed
	}
	verified := slices.Clone(answers)
	for i, addr := range verified {
		if !g.Policy.allows(addr) {
			return nil, ErrForbiddenAddress
		}
		verified[i] = addr.Unmap()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if g.BeforeDial != nil {
		if err := g.BeforeDial(); err != nil {
			return nil, err
		}
	}
	var lastErr error
	for _, addr := range verified {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		conn, err := dialer.DialContext(ctx, network, netip.AddrPortFrom(addr, port).String())
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("%w: %w", ErrDialFailed, lastErr)
}

func parseTarget(network, address string) (string, uint16, error) {
	switch network {
	case "tcp", "tcp4", "tcp6":
	default:
		return "", 0, ErrInvalidDestination
	}
	host, rawPort, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return "", 0, ErrInvalidDestination
	}
	port, err := strconv.ParseUint(rawPort, 10, 16)
	if err != nil || port == 0 {
		return "", 0, ErrInvalidDestination
	}
	return host, uint16(port), nil
}

// Check Zone before Unmap because Unmap discards any zone on IPv4-mapped IPv6
// addresses. Classify into Forbidden, Private (policy-gated), or Public.
func (p Policy) allows(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	addr = addr.Unmap()
	for _, prefix := range forbiddenNetworks {
		if prefix.Contains(addr) {
			return false
		}
	}
	if addr.IsPrivate() || addr.IsLoopback() {
		return p.allowsPrivate(addr)
	}
	return addr.IsGlobalUnicast() && (addr.Is4() || globalIPv6.Contains(addr))
}

func (p Policy) allowsPrivate(addr netip.Addr) bool {
	for _, prefix := range p.AllowedPrivateCIDRs {
		if !prefix.IsValid() || prefix.Bits() == 0 || prefix.Masked() != prefix || prefix.Addr().Is4In6() {
			continue
		}
		if prefix.Contains(addr) && (!addr.IsLoopback() || prefix.Masked().Addr().IsLoopback()) {
			return true
		}
	}
	return false
}
