package egress

import (
	"context"
	"crypto/x509"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/woxQAQ/silo/internal/limiter"
	"github.com/woxQAQ/silo/types"
)

func TestDenyAuditRateLimitIsolatesSandboxesAndPreservesInject(t *testing.T) {
	const realSecret = "Bearer super-secret-token"
	up := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer up.Close()
	pool := x509.NewCertPool()
	pool.AddCert(up.Certificate())

	var mu sync.Mutex
	var events []AuditEvent
	m, err := New(Options{
		RootCAs:        pool,
		Resolver:       publicResolver(),
		DialContext:    targetDialer(up.Listener.Addr().String(), nil),
		DenyAuditRate:  0.001,
		DenyAuditBurst: 3,
		AuditRecord: func(e AuditEvent) error {
			mu.Lock()
			events = append(events, e)
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = m.Close()
	}()

	bind := func(id string, secrets map[string]Secret) Binding {
		t.Helper()
		dir, err := os.MkdirTemp("", "egress-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = os.RemoveAll(dir)
		})
		vsock := filepath.Join(dir, "vsock")
		if err := m.Bind(context.Background(), BindingTarget{
			SandboxID: id,
			TenantID:  "tenant-1",
			VSockPath: vsock,
		}, types.Policy{
			Mode:         "proxy",
			AllowedHosts: []string{"allowed.example.com"},
		}, secrets); err != nil {
			t.Fatal(err)
		}
		b, ok := m.Binding(id)
		if !ok {
			t.Fatalf("missing binding %s", id)
		}
		return b
	}

	b1 := bind("sb-flood", map[string]Secret{
		"API_KEY": {
			Value:       realSecret,
			Hosts:       []string{"allowed.example.com"},
			Header:      "Authorization",
			Placeholder: "Bearer placeholder",
		},
	})
	b2 := bind("sb-other", nil)

	c1 := proxyClient(t, m, b1)
	c2 := proxyClient(t, m, b2)

	// Send 10 denied requests from sb-flood: all must return 403, only burst=3 audited.
	for range 10 {
		resp, err := c1.Get("http://blocked.example.com/")
		_ = readResponse(t, resp, err)
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("blocked request status = %d, want 403", resp.StatusCode)
		}
	}

	count := func(sandboxID, action string) int {
		mu.Lock()
		defer mu.Unlock()
		n := 0
		for _, e := range events {
			if e.SandboxID == sandboxID && e.Action == action {
				n++
			}
		}
		return n
	}

	if got := count("sb-flood", "deny"); got != 3 {
		t.Fatalf("sb-flood deny audit count = %d, want 3 (burst)", got)
	}

	// Exhausting sb-flood's deny bucket must NOT rate-limit its inject or allow events.
	for range 4 {
		req, _ := http.NewRequest(http.MethodGet, "https://allowed.example.com/v1", nil)
		req.Header.Set("Authorization", "Bearer placeholder")
		resp, err := c1.Do(req)
		_ = readResponse(t, resp, err)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("allowed inject request status = %d, want 200", resp.StatusCode)
		}
	}
	if got := count("sb-flood", "inject"); got != 4 {
		t.Fatalf("sb-flood inject audit count = %d, want 4", got)
	}
	if got := count("sb-flood", "allow"); got != 4 {
		t.Fatalf("sb-flood allow audit count = %d, want 4", got)
	}

	// Sibling sandbox sb-other still has its full independent deny burst.
	for range 5 {
		resp, err := c2.Get("http://blocked.example.com/")
		_ = readResponse(t, resp, err)
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("sb-other blocked request status = %d, want 403", resp.StatusCode)
		}
	}
	if got := count("sb-other", "deny"); got != 3 {
		t.Fatalf("sb-other deny audit count = %d, want 3", got)
	}
}

func TestAuditClipsFieldsAfterSecretScrubbingAndRejectsInvalidRates(t *testing.T) {
	for _, bad := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := New(Options{
			DenyAuditRate: bad,
		}); err == nil {
			t.Fatalf("accepted invalid DenyAuditRate %v", bad)
		}
	}
	if _, err := New(Options{
		DenyAuditBurst: -1,
	}); err == nil {
		t.Fatal("accepted negative DenyAuditBurst")
	}

	var got AuditEvent
	m, err := New(Options{
		AuditRecord: func(e AuditEvent) error {
			got = e
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = m.Close()
	}()
	b := &activeBinding{
		info: Binding{
			SandboxID: "sb-1",
			TenantID:  "tenant-1",
		},
		manager: m,
		secrets: []credential{
			{
				value: "TOPSECRETVALUE",
			},
		},
		denyAudit: limiter.NewTokenBucket(10, 100),
	}

	// Place secret straddling byte 253 to verify scrubbing occurs before clipping.
	longHost := strings.Repeat("a", 248) + "TOPSECRETVALUE" + ".example.com"
	longMethod := strings.Repeat("M", 64)
	if err := b.audit(longHost, longMethod, "deny", "destination"); err != nil {
		t.Fatal(err)
	}
	if len(got.Host) > maxAuditHostLen {
		t.Fatalf("host length = %d, want <= %d", len(got.Host), maxAuditHostLen)
	}
	if strings.Contains(got.Host, "TOPSECRET") {
		t.Fatalf("host leaked secret prefix before clipping: %q", got.Host)
	}
	if len(got.Method) != maxAuditMethodLen {
		t.Fatalf("method length = %d, want %d", len(got.Method), maxAuditMethodLen)
	}
}
