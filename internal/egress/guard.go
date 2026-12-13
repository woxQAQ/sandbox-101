package egress

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"

	"github.com/woxQAQ/silo/internal/netguard"
	"github.com/woxQAQ/silo/types"
)

type compiledPolicy struct {
	mode  string
	hosts map[string]struct{}
	ips   netguard.Policy
	max   int
}

func compilePolicy(p types.Policy, allowPrivate bool) (compiledPolicy, error) {
	c := compiledPolicy{
		mode:  p.Mode,
		max:   p.MaxConnections,
		hosts: make(map[string]struct{}),
		ips: netguard.Policy{
			AllowPrivate: allowPrivate,
		},
	}
	if c.mode != "none" && c.mode != "proxy" && c.mode != "direct" {
		return c, errors.New("egress: unsupported network mode")
	}
	if c.max == 0 {
		c.max = 256
	}
	if c.max < 1 || c.max > 65536 {
		return c, errors.New("egress: invalid connection limit")
	}
	for _, h := range p.AllowedHosts {
		h, err := canonicalHost(h)
		if err != nil {
			return c, errors.New("egress: invalid allowed host")
		}
		c.hosts[h] = struct{}{}
	}
	for _, raw := range p.AllowedCIDRs {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil || prefix.Addr().Is4In6() {
			return c, errors.New("egress: invalid allowed CIDR")
		}
		c.ips.AllowedCIDRs = append(c.ips.AllowedCIDRs, prefix.Masked())
	}
	return c, nil
}

// Canonical names deliberately exclude wildcards, zones, userinfo, Unicode and
// ambiguous numeric spellings. IDNs must be supplied as ASCII A-labels.
func canonicalHost(host string) (string, error) {
	if host == "" || strings.ContainsAny(host, "%/@\\\x00\r\n\t ") {
		return "", errDenied
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if addr, err := netip.ParseAddr(host); err == nil {
		if addr.Zone() != "" {
			return "", errDenied
		}
		return addr.Unmap().String(), nil
	}
	if len(host) > 253 {
		return "", errDenied
	}
	numeric := true
	for part := range strings.SplitSeq(host, ".") {
		if len(part) == 0 || len(part) > 63 || part[0] == '-' || part[len(part)-1] == '-' {
			return "", errDenied
		}
		for _, ch := range part {
			if (ch < 'a' || ch > 'z') && (ch < '0' || ch > '9') && ch != '-' {
				return "", errDenied
			}
			if ch < '0' || ch > '9' {
				numeric = false
			}
		}
	}
	if numeric {
		return "", errDenied
	}
	return host, nil
}

func authority(raw, defaultPort string) (string, string, error) {
	host, port, err := net.SplitHostPort(raw)
	if err != nil {
		if defaultPort == "" {
			return "", "", errDenied
		}
		host, port = raw, defaultPort
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = host[1 : len(host)-1]
		}
	}
	host, err = canonicalHost(host)
	if err != nil {
		return "", "", errDenied
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return "", "", errDenied
	}
	return host, strconv.Itoa(p), nil
}

func (b *activeBinding) resolve(ctx context.Context, host string) ([]netip.Addr, error) {
	if len(b.policy.hosts) != 0 {
		if _, ok := b.policy.hosts[host]; !ok {
			return nil, errDenied
		}
	}
	var ips []netip.Addr
	if ip, err := netip.ParseAddr(host); err == nil {
		ips = []netip.Addr{ip}
	} else {
		var err error
		ips, err = b.manager.opts.Resolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, errDenied
		}
	}
	if len(ips) == 0 || len(ips) > 64 {
		return nil, errDenied
	}
	// Validate the ENTIRE answer before dialing even its first address.
	for _, ip := range ips {
		if err := b.policy.ips.CheckIP(ip); err != nil {
			return nil, err
		}
	}
	return ips, nil
}

func (b *activeBinding) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if network != "tcp" && network != "tcp4" && network != "tcp6" {
		return nil, errDenied
	}
	host, port, err := authority(address, "")
	if err != nil {
		return nil, errDenied
	}
	ctx, cancel := context.WithTimeout(ctx, b.manager.opts.DialTimeout)
	defer cancel()
	stop := context.AfterFunc(b.ctx, cancel)
	defer stop()
	if b.ctx.Err() != nil {
		return nil, errRevoked
	}
	var ips []netip.Addr
	if pinned, ok := ctx.Value(resolvedIPsContextKey{}).(resolvedTarget); ok && pinned.host == host && len(pinned.ips) > 0 {
		ips = pinned.ips
	} else {
		ips, err = b.resolve(ctx, host)
		if err != nil {
			return nil, errDenied
		}
	}
	for _, ip := range ips {
		// The resolver is never consulted by the low-level dialer.
		c, err := b.manager.opts.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
		if err != nil {
			continue
		}
		t, err := b.track(&idleConn{
			Conn:    c,
			timeout: b.manager.opts.IdleTimeout,
		}, false)
		if err != nil {
			return nil, err
		}
		return t, nil
	}
	return nil, errors.New("egress: upstream unavailable")
}

// resolveChecked shares the same bounded, revoke-aware timeout as numeric dialing
// and returns the validated IP list for reuse within the same request.
func (b *activeBinding) resolveChecked(parent context.Context, host string) ([]netip.Addr, error) {
	ctx, cancel := context.WithTimeout(parent, b.manager.opts.DialTimeout)
	defer cancel()
	stop := context.AfterFunc(b.ctx, cancel)
	defer stop()
	if b.ctx.Err() != nil {
		return nil, errRevoked
	}
	return b.resolve(ctx, host)
}
