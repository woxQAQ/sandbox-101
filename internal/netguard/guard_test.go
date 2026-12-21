package netguard_test

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"testing"

	"github.com/woxQAQ/silo/internal/netguard"
)

type traceNet struct {
	answers     []netip.Addr
	lookupErr   error
	steps       []string
	unreachable string
	conn        net.Conn
}

func (t *traceNet) LookupNetIP(_ context.Context, network, host string) ([]netip.Addr, error) {
	t.steps = append(t.steps, network+" "+host)
	return t.answers, t.lookupErr
}

func (t *traceNet) DialContext(_ context.Context, network, address string) (net.Conn, error) {
	t.steps = append(t.steps, network+" "+address)
	if t.conn == nil || address == t.unreachable {
		return nil, errors.New("unreachable")
	}
	return t.conn, nil
}

func TestGuardRejectsMixedAndForbiddenAnswersBeforeHook(t *testing.T) {
	public := netip.MustParseAddr("8.8.8.8")
	for _, raw := range []string{
		"",
		"0.0.0.0",
		"0.1.2.3",
		"10.0.0.1",
		"100.100.100.200",
		"127.0.0.2",
		"168.63.129.16",
		"169.254.169.254",
		"172.31.255.255",
		"192.168.0.1",
		"192.0.0.8",
		"192.0.2.1",
		"192.31.196.1",
		"192.52.193.1",
		"192.88.99.1",
		"192.175.48.1",
		"198.19.255.255",
		"198.51.100.5",
		"203.0.113.1",
		"224.0.0.1",
		"240.0.0.1",
		"255.255.255.255",
		"::",
		"::1",
		"::ffff:169.254.169.254",
		"::ffff:10.1.2.3",
		"::ffff:1.1.1.1%eth0",
		"::127.0.0.1",
		"64:ff9b::a9fe:a9fe",
		"2001::1",
		"2001:2::1",
		"2001:db8::1",
		"2002:7f00:1::",
		"2620:4f:8000::1",
		"3ffe::1",
		"3fff::1",
		"fd00:ec2::254",
		"fe80::1",
		"fec0::1",
		"ff02::1",
		"2606:4700:4700::1111%eth0",
	} {
		var addr netip.Addr
		if raw != "" {
			addr = netip.MustParseAddr(raw)
		}
		tr := &traceNet{
			answers: []netip.Addr{public, addr},
		}
		guard := netguard.Guard{
			Resolver: tr,
			Dialer:   tr,
			BeforeDial: func() error {
				tr.steps = append(tr.steps, "before")
				return nil
			},
		}
		conn, err := guard.DialContext(t.Context(), "tcp", "example.org:443")
		if !errors.Is(err, netguard.ErrForbiddenAddress) || conn != nil || !slices.Equal(tr.steps, []string{"ip example.org"}) {
			t.Errorf("unsafe answer %q reached %v, err %v", raw, tr.steps, err)
		}
	}
}

func TestGuardPolicyCannotOverrideForbiddenOrOverbroadLoopback(t *testing.T) {
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()

	for _, tc := range []struct {
		name    string
		addr    string
		cidrs   []string
		allowed bool
	}{
		{"private matched", "10.1.2.3", []string{"10.0.0.0/8"}, true},
		{"mapped private matched", "::ffff:10.1.2.3", []string{"10.0.0.0/8"}, true},
		{"loopback matched by loopback prefix", "127.0.0.1", []string{"127.0.0.0/8"}, true},
		{"loopback rejected by overbroad prefix", "127.0.0.1", []string{"126.0.0.0/7"}, false},
		{"aws ipv6 metadata overrides fd00 allowlist", "fd00:ec2::254", []string{"fd00::/8"}, false},
		{"link-local overrides allowlist", "169.254.169.254", []string{"169.254.0.0/16"}, false},
		{"cgnat overrides allowlist", "100.100.100.200", []string{"100.64.0.0/10"}, false},
		{"special-use overrides allowlist", "192.31.196.1", []string{"192.31.196.0/24"}, false},
		{"zero-length prefix ignored", "10.1.2.3", []string{"0.0.0.0/0"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cidrs := make([]netip.Prefix, len(tc.cidrs))
			for i, raw := range tc.cidrs {
				cidrs[i] = netip.MustParsePrefix(raw)
			}
			tr := &traceNet{
				answers: []netip.Addr{netip.MustParseAddr(tc.addr)},
				conn:    client,
			}
			guard := netguard.Guard{
				Resolver: tr,
				Dialer:   tr,
				Policy: netguard.Policy{
					AllowedPrivateCIDRs: cidrs,
				},
			}
			conn, err := guard.DialContext(t.Context(), "tcp", "registry.internal:5000")
			if tc.allowed && (err != nil || conn != client) {
				t.Fatalf("expected allowed dial, got conn=%v err=%v", conn, err)
			}
			if !tc.allowed && !errors.Is(err, netguard.ErrForbiddenAddress) {
				t.Fatalf("expected forbidden error, got conn=%v err=%v", conn, err)
			}
		})
	}
}

func TestGuardPinsVerifiedFallbackAndRespectsBeforeDial(t *testing.T) {
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()

	tr := &traceNet{
		answers: []netip.Addr{
			netip.MustParseAddr("::ffff:1.1.1.1"),
			netip.MustParseAddr("2606:4700:4700::1111"),
		},
		unreachable: "1.1.1.1:8443",
		conn:        client,
	}
	guard := netguard.Guard{
		Resolver: tr,
		Dialer:   tr,
		BeforeDial: func() error {
			tr.steps = append(tr.steps, "audit")
			// Mutating the original answer slice must not affect verified targets.
			tr.answers[1] = netip.MustParseAddr("169.254.169.254")
			return nil
		},
	}
	conn, err := guard.DialContext(t.Context(), "tcp", "example.org:8443")
	want := []string{"ip example.org", "audit", "tcp 1.1.1.1:8443", "tcp [2606:4700:4700::1111]:8443"}
	if err != nil || conn != client || !slices.Equal(tr.steps, want) {
		t.Fatalf("steps %v, err %v", tr.steps, err)
	}

	abort := errors.New("audit unavailable")
	tr2 := &traceNet{
		answers: []netip.Addr{netip.MustParseAddr("8.8.8.8")},
		conn:    client,
	}
	guard2 := netguard.Guard{
		Resolver: tr2,
		Dialer:   tr2,
		BeforeDial: func() error {
			tr2.steps = append(tr2.steps, "audit")
			return abort
		},
	}
	if _, err := guard2.DialContext(t.Context(), "tcp", "example.org:443"); !errors.Is(err, abort) || !slices.Equal(tr2.steps, []string{"ip example.org", "audit"}) {
		t.Fatalf("BeforeDial failure did not block dial: steps=%v err=%v", tr2.steps, err)
	}
}
