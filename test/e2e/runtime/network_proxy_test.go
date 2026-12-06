//go:build linux && privileged

package runtime_test

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/dataplane"
	"github.com/woxQAQ/haven/internal/egress"
	rtharness "github.com/woxQAQ/haven/test/harness/runtime"
	"github.com/woxQAQ/haven/types"
)

// runGuestProxyAndSecrets exercises the full real-KVM proxy egress chain:
// guest curl -> sandbox-agent 127.0.0.1:3128 -> virtio-vsock 2049 -> CH ->
// ProxySockets-owned <vsock>_2049 -> Haven MITM egress -> local HTTPS upstream.
// It verifies placeholder-only guest env, authorized secret injection, response
// redaction, disallowed host & placeholder-leak rejection, audit.jsonl records,
// and immediate revocation when live Configure switches proxy -> none.
func runGuestProxyAndSecrets(t *testing.T, ctx context.Context, dep *rtharness.Deployment) {
	const (
		realSecretValue   = "e2e-host-only-secret-value-99421"
		customPlaceholder = "haven-placeholder-e2e-token"
	)

	for _, addr := range []string{rtharness.ProxyAllowedIP, rtharness.ProxyDeniedIP} {
		if out, err := exec.CommandContext(ctx, "ip", "addr", "replace", addr+"/32", "dev", "lo").CombinedOutput(); err != nil {
			t.Fatalf("assign proxy loopback target %s: %v: %s", addr, err, out)
		}
	}

	var (
		mu             sync.Mutex
		seenHeaders    []string
		deniedRequests int
	)

	allowedLn, err := tls.Listen("tcp4", rtharness.ProxyAllowedIP+":0", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{dep.UpstreamTLSCert},
	})
	if err != nil {
		t.Fatalf("listen allowed HTTPS upstream: %v", err)
	}
	allowedPort := allowedLn.Addr().(*net.TCPAddr).Port
	allowedSrv := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seenHeaders = append(seenHeaders, r.Header.Get("X-API-Key"))
			mu.Unlock()
			w.Header().Set("Content-Type", "text/plain")
			// Intentionally echo the injected secret to prove Haven scrubs response bodies.
			_, _ = fmt.Fprintf(w, "upstream-ok leaked=%s", r.Header.Get("X-API-Key"))
		}),
	}
	go func() {
		_ = allowedSrv.Serve(allowedLn)
	}()
	t.Cleanup(func() {
		_ = allowedSrv.Close()
	})

	deniedLn, err := net.Listen("tcp4", rtharness.ProxyDeniedIP+":0")
	if err != nil {
		t.Fatalf("listen denied upstream: %v", err)
	}
	deniedPort := deniedLn.Addr().(*net.TCPAddr).Port
	deniedSrv := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			deniedRequests++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}),
	}
	go func() {
		_ = deniedSrv.Serve(deniedLn)
	}()
	t.Cleanup(func() {
		_ = deniedSrv.Close()
	})

	// Setup: isolated tenant with host-only credentials bound to ProxyAllowedIP.
	tenant := dep.NewTenant(t, ctx, "proxy-egress", 2, 2048)
	cred := tenant.CreateCredentials(t, ctx, types.CredentialsRequest{
		Credentials: map[string]types.CredentialInput{
			"API_KEY": {
				Value:       realSecretValue,
				Hosts:       []string{rtharness.ProxyAllowedIP},
				Header:      "X-API-Key",
				Placeholder: customPlaceholder,
			},
		},
	})

	sb := tenant.Claim(t, ctx, "proxy-claim", types.Command{
		TTLSeconds:         600,
		CredentialsVersion: cred.Version,
		Policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{rtharness.ProxyAllowedIP},
		},
	})
	dep.Inventory.AssertVerified(t, ctx, sb.VMID())

	// Guard Assertion: guest must contain curl and see ONLY the placeholder, never the real secret.
	envCheck := sb.MustExec(t, ctx, `command -v curl >/dev/null || exit 127; printf '%s|%s|%s' "$API_KEY" "$HTTPS_PROXY" "$CURL_CA_BUNDLE"`)
	parts := strings.Split(envCheck, "|")
	if len(parts) != 3 || parts[0] != customPlaceholder || parts[1] != "http://127.0.0.1:3128" || parts[2] == "" {
		t.Fatalf("unexpected guest proxy/secret env: %q", envCheck)
	}
	if strings.Contains(envCheck, realSecretValue) {
		t.Fatal("real host-only secret leaked into guest environment")
	}

	// Exercise & Verify 1: Allowed HTTPS request through Haven MITM injects real secret
	// to upstream and redacts any reflected secret from the response returned to guest.
	body := sb.MustExec(t, ctx, fmt.Sprintf(
		`curl -fsS --max-time 10 -H "X-API-Key: $API_KEY" "https://%s:%d/secret"`,
		rtharness.ProxyAllowedIP, allowedPort,
	))
	if !strings.HasPrefix(body, "upstream-ok leaked=") {
		t.Fatalf("unexpected proxied HTTPS response: %q", body)
	}
	if strings.Contains(body, realSecretValue) {
		t.Fatalf("response body leaked real secret back to guest: %q", body)
	}
	mu.Lock()
	gotHeaders := append([]string(nil), seenHeaders...)
	mu.Unlock()
	if len(gotHeaders) != 1 || gotHeaders[0] != realSecretValue {
		t.Fatalf("upstream did not receive injected real secret: %+v", gotHeaders)
	}

	// Exercise & Verify 2: Disallowed host is blocked by egress policy.
	code, _, _, err := sb.Exec(ctx, fmt.Sprintf(
		`curl -fsS --max-time 5 "http://%s:%d/blocked"`,
		rtharness.ProxyDeniedIP, deniedPort,
	))
	if err == nil && code == 0 {
		t.Fatal("disallowed host unexpectedly succeeded through proxy")
	}
	mu.Lock()
	gotDenied := deniedRequests
	mu.Unlock()
	if gotDenied != 0 {
		t.Fatalf("disallowed upstream received %d requests, want 0", gotDenied)
	}

	// Exercise & Verify 3: Placeholder exfiltration via URL query string is rejected.
	code, _, _, err = sb.Exec(ctx, fmt.Sprintf(
		`curl -fsS --max-time 5 "https://%s:%d/exfil?leak=$API_KEY"`,
		rtharness.ProxyAllowedIP, allowedPort,
	))
	if err == nil && code == 0 {
		t.Fatal("placeholder leak in URL query string was not rejected")
	}

	// Verify audit.jsonl recorded inject, allow, and deny events for this sandbox.
	auditPath := filepath.Join(dep.StateDir, "audit", dataplane.AuditActiveName)
	rawAudit, err := os.ReadFile(auditPath)
	if err != nil {
		t.Fatalf("read egress audit log %s: %v", auditPath, err)
	}
	actions := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(rawAudit)), "\n") {
		if line == "" {
			continue
		}
		var ev egress.AuditEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("invalid audit JSONL line %q: %v", line, err)
		}
		if ev.SandboxID == sb.ID() {
			actions[ev.Action] = true
		}
	}
	for _, want := range []string{"inject", "allow", "deny"} {
		if !actions[want] {
			t.Fatalf("audit.jsonl missing %q event for sandbox %s; got actions=%v", want, sb.ID(), actions)
		}
	}

	// Exercise & Verify 4: Live Configure switching proxy -> none revokes the egress portal.
	if _, err := tenant.Client.Configure(ctx, sb.ID(), "proxy-to-none", types.Command{
		Action:     types.ActionConfigure,
		SandboxID:  sb.ID(),
		TTLSeconds: 600,
		Policy:     types.Policy{Mode: types.PolicyModeNone},
	}); err != nil {
		t.Fatalf("configure proxy -> none: %v", err)
	}
	code, _, _, err = sb.Exec(ctx, fmt.Sprintf(
		`curl -fsS --max-time 5 --proxy http://127.0.0.1:3128 "https://%s:%d/after-revoke"`,
		rtharness.ProxyAllowedIP, allowedPort,
	))
	if err == nil && code == 0 {
		t.Fatal("proxy request succeeded after live Configure switched mode to none")
	}

	t.Log("real guest HTTPS proxy + MITM secret injection + response redaction + audit + live configure revocation passed")
}
