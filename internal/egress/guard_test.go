package egress

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"testing"

	"github.com/woxQAQ/silo/internal/netguard"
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

func (g *guardTrace) guard() netguard.Guard {
	return netguard.Guard{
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
		_, err := dialVerified(t.Context(), g.guard(), host, 443)
		if err == nil || len(g.steps) != 0 {
			t.Errorf("host %q reached %v, err %v", host, g.steps, err)
		}
	}
}

func TestGuardNormalizesCanonicalHostBeforeDial(t *testing.T) {
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()
	g := &guardTrace{
		answers: []netip.Addr{netip.MustParseAddr("1.1.1.1")},
		conn:    client,
	}
	conn, err := dialVerified(t.Context(), g.guard(), "EXAMPLE.Org.", 8443)
	want := []string{"ip example.org", "audit", "tcp 1.1.1.1:8443"}
	if err != nil || conn != client || !slices.Equal(g.steps, want) {
		t.Fatalf("steps %v, err %v", g.steps, err)
	}
}
