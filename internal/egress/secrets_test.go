package egress

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func TestHTTPSSecretInjectionAndNonLeak(t *testing.T) {
	const real = "Bearer host-only-real-secret"
	var observed atomic.Int32
	up := httptest.NewTLSServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != real || r.Header.Get("X-API-Key") != "second-host-only-secret" {
				t.Error("missing injected credentials")
			}
			observed.Add(1)
			w.Header().Set("X-Reflection", real)
			w.Header().Set("Trailer", "X-Trailer-Reflection")
			_, _ = io.WriteString(w, "prefix "+real+" suffix")
			w.Header().Set("X-Trailer-Reflection", real)
		}),
	)
	defer up.Close()
	pool := x509.NewCertPool()
	pool.AddCert(up.Certificate())
	var mu sync.Mutex
	var events []AuditEvent
	m, b := newTestManager(
		t,
		Options{
			RootCAs:     pool,
			DialContext: targetDialer(up.Listener.Addr().String(), nil),
			AuditRecord: func(e AuditEvent) error {
				mu.Lock()
				events = append(events, e)
				mu.Unlock()
				return nil
			},
		},
		types.Policy{
			Mode: "proxy",
		},
		map[string]Secret{
			"API_TOKEN": {
				Value:       real,
				Hosts:       []string{"example.com"},
				Header:      "Authorization",
				Placeholder: "Bearer phantom",
			},
			"API_KEY": {
				Value:  "second-host-only-secret",
				Hosts:  []string{"example.com"},
				Header: "X-API-Key",
			},
		},
	)
	client := proxyClient(t, m, b)
	req, _ := http.NewRequest("GET", "https://example.com/check", nil)
	req.Header.Set("Authorization", "Bearer phantom")
	resp, err := client.Do(req)
	body := readResponse(t, resp, err)
	if resp.StatusCode != 200 || observed.Load() != 1 || !strings.Contains(body, "[redacted]") ||
		strings.Contains(body, real) ||
		strings.Contains(resp.Header.Get("X-Reflection"), real) ||
		strings.Contains(resp.Trailer.Get("X-Trailer-Reflection"), real) {
		t.Fatalf("unexpected response: %d %q %#v", resp.StatusCode, body, resp.Header)
	}
	mu.Lock()
	data, _ := json.Marshal(events)
	mu.Unlock()
	if strings.Contains(string(data), real) || strings.Contains(string(data), "second-host-only-secret") ||
		strings.Contains(string(data), "API_TOKEN") {
		t.Fatalf("audit leaked a secret: %s", data)
	}
	if !strings.Contains(string(data), `"action":"inject"`) ||
		!strings.Contains(string(data), `"tenant_id":"tenant-1"`) {
		t.Fatalf("injection was not audited: %s", data)
	}
	for _, u := range []string{
		"https://attacker.example.com/",
		"http://example.com/",
		"http://attacker.example.com/",
	} {
		req, _ := http.NewRequest("GET", u, nil)
		req.Header.Set("Authorization", "Bearer phantom")
		resp, err := client.Do(req)
		body := readResponse(t, resp, err)
		if resp.StatusCode != 403 || strings.Contains(body, real) {
			t.Fatalf("placeholder escaped: %s %d %q", u, resp.StatusCode, body)
		}
	}
	if observed.Load() != 1 {
		t.Fatal("unauthorized requests reached upstream")
	}
}

func TestRedactionSurvivesFragmentedUpstreamBody(t *testing.T) {
	const real = "Bearer host-only-fragmented-secret"
	// The upstream flushes inside the secret so the client-facing body arrives
	// in pieces; redaction must match across chunk boundaries, not per read.
	up := httptest.NewTLSServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cut := len(real) / 2
			_, _ = io.WriteString(w, "prefix "+real[:cut])
			w.(http.Flusher).Flush()
			_, _ = io.WriteString(w, real[cut:]+" suffix")
		}),
	)
	defer up.Close()
	pool := x509.NewCertPool()
	pool.AddCert(up.Certificate())
	m, b := newTestManager(
		t,
		Options{
			RootCAs:     pool,
			DialContext: targetDialer(up.Listener.Addr().String(), nil),
		},
		types.Policy{
			Mode: "proxy",
		},
		map[string]Secret{
			"API_TOKEN": {
				Value:  real,
				Hosts:  []string{"example.com"},
				Header: "Authorization",
			},
		},
	)
	resp, err := proxyClient(t, m, b).Get("https://example.com/")
	body := readResponse(t, resp, err)
	if strings.Contains(body, real) || body != "prefix [redacted] suffix" {
		t.Fatalf("fragmented secret leaked through the proxy body: %q", body)
	}
}

func TestCredentialsRequireAuditAndEncodedPlaceholdersAreDenied(t *testing.T) {
	m, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	secrets := map[string]Secret{
		"key": {
			Value:       "host-secret",
			Hosts:       []string{"example.com"},
			Header:      "Authorization",
			Placeholder: "Bearer phantom",
		},
	}
	if err := m.Bind(context.Background(), BindingTarget{
		SandboxID: "s",
		TenantID:  "t",
		VSockPath: "/tmp/unused",
	}, types.Policy{
		Mode: "proxy",
	}, secrets); err == nil {
		t.Fatal("credentials activated without an audit sink")
	}
	m2, b := newTestManager(t, Options{}, types.Policy{
		Mode: "proxy",
	}, secrets)
	resp, _ := get(t, proxyClient(t, m2, b), "https://attacker.example.com/?token=Bearer+phantom")
	if resp.StatusCode != 403 {
		t.Fatal("encoded placeholder was forwarded")
	}
}

func TestMultiHeaderContentEncodingDenied(t *testing.T) {
	cases := []struct {
		name    string
		headers []string
	}{
		{
			name:    "identity_then_gzip",
			headers: []string{"identity", "gzip"},
		},
		{
			name:    "empty_then_gzip",
			headers: []string{"", "gzip"},
		},
		{
			name:    "comma_separated",
			headers: []string{"identity, gzip"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for _, h := range tc.headers {
					w.Header().Add("Content-Encoding", h)
				}
				_, _ = io.WriteString(w, "compressed-payload")
			}))
			defer up.Close()
			pool := x509.NewCertPool()
			pool.AddCert(up.Certificate())
			m, b := newTestManager(t, Options{
				RootCAs:     pool,
				DialContext: targetDialer(up.Listener.Addr().String(), nil),
			}, types.Policy{
				Mode: "proxy",
			}, map[string]Secret{
				"API_TOKEN": {
					Value:  "host-secret-value",
					Hosts:  []string{"example.com"},
					Header: "Authorization",
				},
			})
			resp, err := proxyClient(t, m, b).Get("https://example.com/")
			_ = readResponse(t, resp, err)
			if resp.StatusCode != http.StatusBadGateway {
				t.Fatalf("expected 502 for Content-Encoding %v, got %d", tc.headers, resp.StatusCode)
			}
		})
	}
}

func TestAuditScrubsLongestSecretFirst(t *testing.T) {
	var mu sync.Mutex
	var events []AuditEvent
	m, _ := newTestManager(t, Options{
		AuditRecord: func(e AuditEvent) error {
			mu.Lock()
			events = append(events, e)
			mu.Unlock()
			return nil
		},
	}, types.Policy{
		Mode: "proxy",
	}, map[string]Secret{
		"A": {
			Value:  "tok",
			Hosts:  []string{"example.com"},
			Header: "X-A",
		},
		"B": {
			Value:  "tok-real-secret",
			Hosts:  []string{"example.com"},
			Header: "X-B",
		},
	})
	m.mu.Lock()
	b := m.bindings["sandbox-1"]
	m.mu.Unlock()
	if err := b.audit("tok-real-secret", "GET", "allow", ""); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 1 || events[0].Host != "[redacted]" {
		t.Fatalf("expected full longest-first redaction, got %+v", events)
	}
}
