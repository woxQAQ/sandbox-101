package egress

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"testing"
)

type guardTrace struct {
	answers     []netip.Addr
	lookupErr   error
	steps       []string
	unreachable string
	conn        net.Conn
}

func (g *guardTrace) LookupNetIP(_ context.Context, network, host string) ([]netip.Addr, error) {
	g.steps = append(g.steps, network+" "+host)
	return g.answers, g.lookupErr
}

func (g *guardTrace) DialContext(_ context.Context, network, address string) (net.Conn, error) {
	g.steps = append(g.steps, network+" "+address)
	if g.conn == nil || address == g.unreachable {
		return nil, errors.New("unreachable")
	}
	return g.conn, nil
}

func (g *guardTrace) config() DialGuardConfig {
	return DialGuardConfig{
		Resolver: g,
		Dialer:   g,
		BeforeDial: func() error {
			g.steps = append(g.steps, "audit")
			return nil
		},
	}
}

func TestGuardRejectsAmbiguousAuthorityBeforeLookup(t *testing.T) {
	for _, host := range []string{
		"",
		"*.example.org",
		"example.org..",
		" example.org",
		"K.example.org",
		"example.org:443",
		"127.0.0.1.",
		"::1",
		"a@b.org",
		"a.org/path",
	} {
		g := new(guardTrace)
		_, _, err := ResolveAndDialVerified(t.Context(), g.config(), host, 443)
		if err == nil || len(g.steps) != 0 {
			t.Errorf("host %q reached %v, err %v", host, g.steps, err)
		}
	}
}

func TestGuardRejectsEntireMixedAnswerBeforeAudit(t *testing.T) {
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
		"192.88.99.1",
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
		"::127.0.0.1",
		"64:ff9b::a9fe:a9fe",
		"2001::1",
		"2001:2::1",
		"2001:db8::1",
		"2002:7f00:1::",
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
		g := &guardTrace{
			answers: []netip.Addr{public, addr},
		}
		cfg := g.config()
		cfg.AllowLoopbackForTesting = !addr.IsLoopback()
		conn, ip, err := ResolveAndDialVerified(t.Context(), cfg, "example.org", 443)
		if err == nil || conn != nil || ip.IsValid() || !slices.Equal(g.steps, []string{"ip example.org"}) {
			t.Errorf("unsafe answer %q reached %v, ip %v, err %v", raw, g.steps, ip, err)
		}
	}
}

func TestGuardLoopbackOverrideRejectsZones(t *testing.T) {
	for _, raw := range []string{"127.0.0.1", "::1", "::ffff:127.0.0.1", "::1%eth0"} {
		g := &guardTrace{
			answers: []netip.Addr{netip.MustParseAddr(raw)},
		}
		cfg := g.config()
		cfg.AllowLoopbackForTesting = true
		_, _, err := ResolveAndDialVerified(t.Context(), cfg, "example.org", 443)
		want := []string{"ip example.org"}
		if raw != "::1%eth0" {
			want = append(want, "audit", "tcp "+net.JoinHostPort(g.answers[0].Unmap().String(), "443"))
		}
		if err == nil || !slices.Equal(g.steps, want) {
			t.Errorf("loopback %s reached %v, err %v", raw, g.steps, err)
		}
	}
}

func TestGuardRequiresCompleteDNSAnswer(t *testing.T) {
	for _, g := range []*guardTrace{
		{},
		{
			answers:   []netip.Addr{netip.MustParseAddr("1.1.1.1")},
			lookupErr: context.DeadlineExceeded,
		},
	} {
		_, _, err := ResolveAndDialVerified(t.Context(), g.config(), "example.org", 443)
		if err == nil || len(g.steps) != 1 {
			t.Errorf("incomplete answer reached %v, err %v", g.steps, err)
		}
	}
}

func TestGuardPinsVerifiedFallbackAcrossAudit(t *testing.T) {
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()
	v6 := netip.MustParseAddr("2606:4700:4700::1111")
	g := &guardTrace{
		answers:     []netip.Addr{netip.MustParseAddr("::ffff:1.1.1.1"), v6},
		unreachable: "1.1.1.1:8443",
		conn:        client,
	}
	cfg := g.config()
	cfg.BeforeDial = func() error {
		g.steps = append(g.steps, "audit")
		g.answers[1] = netip.MustParseAddr("169.254.169.254")
		return nil
	}
	conn, ip, err := ResolveAndDialVerified(t.Context(), cfg, "EXAMPLE.Org.", 8443)
	want := []string{"ip example.org", "audit", "tcp 1.1.1.1:8443", "tcp [2606:4700:4700::1111]:8443"}
	if err != nil || conn != client || ip != v6 || !slices.Equal(g.steps, want) {
		t.Fatalf("steps %v, connected to %v, err %v", g.steps, ip, err)
	}
}
