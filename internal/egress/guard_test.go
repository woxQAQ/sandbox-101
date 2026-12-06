package egress

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/haven/types"
)

func TestGuardRejectsSpecialAndMixedAnswers(t *testing.T) {
	blocked := []string{
		"0.0.0.0",
		"10.1.2.3",
		"100.64.1.1",
		"100.100.100.200",
		"127.0.0.1",
		"169.254.169.254",
		"172.16.0.1",
		"192.168.1.1",
		"192.0.0.8",
		"192.0.2.1",
		"198.18.0.1",
		"198.51.100.1",
		"203.0.113.1",
		"224.0.0.1",
		"240.0.0.1",
		"255.255.255.255",
		"168.63.129.16",
		"::",
		"::1",
		"::ffff:127.0.0.1",
		"::ffff:10.0.0.1",
		"64:ff9b::808:808",
		"64:ff9b:1::a00:1",
		"2001::1",
		"2001:db8::1",
		"2002:808:808::1",
		"3fff::1",
		"fc00::1",
		"fe80::1",
		"ff02::1",
	}
	var resolved atomic.Value
	resolved.Store([]netip.Addr{
		netip.MustParseAddr("127.0.0.1"),
	})
	var dials atomic.Int32
	m, b := newTestManager(
		t,
		Options{
			Resolver: resolverFunc(
				func(context.Context, string, string) ([]netip.Addr, error) {
					return resolved.Load().([]netip.Addr), nil
				},
			),
			DialContext: func(context.Context, string, string) (net.Conn, error) {
				dials.Add(1)
				return nil, errors.New("fixture dial blocked")
			},
		},
		types.Policy{
			Mode: "proxy",
		},
		nil,
	)
	client := proxyClient(t, m, b)
	for _, raw := range blocked {
		resolved.Store([]netip.Addr{
			netip.MustParseAddr(raw),
		})
		before := dials.Load()
		resp, _ := get(t, client, "http://example.com/")
		if resp.StatusCode != http.StatusForbidden || dials.Load() != before {
			t.Errorf("accepted special/reserved %s: status=%d dials=%d", raw, resp.StatusCode, dials.Load()-before)
		}
	}
	for _, raw := range []string{
		"8.8.8.8",
		"::ffff:8.8.8.8",
		"2606:4700:4700::1111",
	} {
		resolved.Store([]netip.Addr{
			netip.MustParseAddr(raw),
		})
		before := dials.Load()
		resp, _ := get(t, client, "http://example.com/")
		if resp.StatusCode == http.StatusForbidden || dials.Load() != before+1 {
			t.Errorf("blocked public address %s: status=%d dials=%d", raw, resp.StatusCode, dials.Load()-before)
		}
	}
	resolved.Store([]netip.Addr{
		netip.MustParseAddr("8.8.8.8"),
		netip.MustParseAddr("127.0.0.1"),
	})
	beforeMixed := dials.Load()
	resp, _ := get(t, client, "http://example.com/")
	if resp.StatusCode != http.StatusForbidden || dials.Load() != beforeMixed {
		t.Fatal("mixed DNS answer allowed a dial")
	}
}

func TestDNSRebindingAndUpstreamTLSVerification(t *testing.T) {
	var lookups, dials atomic.Int32
	var dialedAddr atomic.Value
	m, b := newTestManager(
		t,
		Options{
			Resolver: resolverFunc(
				func(context.Context, string, string) ([]netip.Addr, error) {
					if lookups.Add(1) == 1 {
						return []netip.Addr{
							netip.MustParseAddr("8.8.8.8"),
						}, nil
					}
					return []netip.Addr{
						netip.MustParseAddr("127.0.0.1"),
					}, nil
				},
			),
			DialContext: func(_ context.Context, _, addr string) (net.Conn, error) {
				dials.Add(1)
				dialedAddr.Store(addr)
				return nil, errors.New("unreachable")
			},
		},
		types.Policy{
			Mode: "proxy",
		},
		nil,
	)
	r, _ := get(t, proxyClient(t, m, b), "http://example.com/")
	// Single-resolution IP pinning prevents DNS rebinding: the second lookup
	// returning 127.0.0.1 is never performed and DialContext only sees 8.8.8.8:80.
	if r.StatusCode != 502 || lookups.Load() != 1 || dials.Load() != 1 || dialedAddr.Load() != "8.8.8.8:80" {
		t.Fatalf("unexpected pinned dial behavior: status=%d lookups=%d dials=%d addr=%v", r.StatusCode, lookups.Load(), dials.Load(), dialedAddr.Load())
	}
	var reached atomic.Int32
	up := httptest.NewTLSServer(
		http.HandlerFunc(
			func(http.ResponseWriter, *http.Request) {
				reached.Add(1)
			},
		),
	)
	defer up.Close()
	m2, b2 := newTestManager(
		t,
		Options{
			DialContext: targetDialer(up.Listener.Addr().String(), nil),
		},
		types.Policy{
			Mode: "proxy",
		},
		map[string]Secret{
			"key": {
				Value: "host-secret",
				Hosts: []string{
					"example.com",
				},
				Header: "X-Key",
			},
		},
	)
	r, _ = get(t, proxyClient(t, m2, b2), "https://example.com/")
	if r.StatusCode != 502 || reached.Load() != 0 {
		t.Fatal("untrusted upstream received credential")
	}
}

func TestPrivateCIDROptInRequiresExplicitAllowance(t *testing.T) {
	policy := types.Policy{
		Mode: "proxy",
		AllowedCIDRs: []string{
			"10.2.0.0/16",
			"169.254.0.0/16",
			"64:ff9b::/96",
		},
	}
	resolve := func(_ context.Context, _, host string) ([]netip.Addr, error) {
		return []netip.Addr{
			netip.MustParseAddr(host),
		}, nil
	}
	for _, enabled := range []bool{
		false,
		true,
	} {
		var dials atomic.Int32
		m, b := newTestManager(
			t,
			Options{
				AllowPrivateCIDRs: enabled,
				Resolver:          resolverFunc(resolve),
				DialContext: func(context.Context, string, string) (net.Conn, error) {
					dials.Add(1)
					return nil, errors.New("dialed")
				},
			},
			policy,
			nil,
		)
		client := proxyClient(t, m, b)
		resp, _ := get(t, client, "http://10.2.3.4/")
		if allowed := resp.StatusCode != 403 && dials.Load() == 1; allowed != enabled {
			t.Fatalf("private CIDR opt-in ignored: enabled=%v status=%d dials=%d", enabled, resp.StatusCode, dials.Load())
		}
		for _, raw := range []string{
			"http://10.3.3.4/",
			"http://169.254.169.254/",
			"http://[64:ff9b::808:808]/",
		} {
			resp, _ := get(t, client, raw)
			if resp.StatusCode != 403 {
				t.Fatalf("exempted %s outside the opt-in allowance", raw)
			}
		}
	}
}

func TestRevokeCancelsInFlightNumericDial(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})
	m, b := newTestManager(
		t,
		Options{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				close(started)
				<-ctx.Done()
				close(stopped)
				return nil, ctx.Err()
			},
		},
		types.Policy{
			Mode: "proxy",
		},
		nil,
	)
	client := proxyClient(t, m, b)
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := client.Get("http://example.com/")
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("numeric dial did not start")
	}
	if err := m.Revoke("sandbox-1"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("revoke did not cancel dial")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("request survived revoke")
	}
}
