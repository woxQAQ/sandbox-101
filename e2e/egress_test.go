package e2e

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

const (
	upstreamHost = "upstream.test"
	headerSecret = "silo-private-header-8427"
	tokenSecret  = "silo-private-token-6193"
)

// The namespace has one upstream. Rendezvous only after the complete injected
// request arrives, then observe the proxy closing its side of the connection.
var upstreamConnections atomic.Uint64
var liveUpstream = make(chan context.Context)

func upstream(t *testing.T, dir string) string {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	// Pin this self-signed server certificate as the proxy's trust anchor.
	cert := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		DNSNames:              []string{upstreamHost},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, priv)
	must(t, err)
	path := filepath.Join(dir, "upstream.pem")
	must(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: der,
	}), 0644))
	must(t, os.Chmod(path, 0644))
	ln, err := net.Listen("tcp4", "11.22.33.44:443")
	must(t, err)
	server := &http.Server{
		Handler: http.HandlerFunc(serveUpstream),
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew {
				upstreamConnections.Add(1)
			}
		},
		ReadHeaderTimeout: 5 * time.Second,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{
				{
					Certificate: [][]byte{der},
					PrivateKey:  priv,
				},
			},
		},
	}
	t.Cleanup(func() {
		must(t, server.Close())
	})
	go func() {
		if err := server.ServeTLS(ln, "", ""); !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	}()
	return path
}

func serveUpstream(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1024))
	if err != nil || r.Host != upstreamHost || r.TLS.ServerName != upstreamHost {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if !slices.Equal(r.Header.Values("Authorization"), []string{headerSecret}) ||
		r.URL.Query().Get("token") != tokenSecret || string(body) != "body="+tokenSecret {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch r.URL.Path {
	case "/reflect":
		w.Header().Set("X-Reflection", "header="+headerSecret)
		_, _ = w.Write(body)
	case "/live":
		select {
		case liveUpstream <- r.Context():
			<-r.Context().Done()
		case <-r.Context().Done():
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (n *node) checkEgress(t *testing.T, client *sdk.Client, box types.Sandbox, s *sdk.Session) types.Sandbox {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	log, err := os.Open(n.audit)
	must(t, err)
	defer log.Close()
	_, err = log.Seek(0, io.SeekEnd)
	must(t, err)
	set := func(spec types.EgressSpec) {
		t.Helper()
		next, err := client.SetEgress(ctx, types.SetEgressRequest{
			SandboxID:        box.ID,
			ExpectedRevision: box.Revision,
			Egress:           spec,
		})
		must(t, err)
		if next.ID != box.ID || next.Revision != box.Revision+1 || !slices.Equal(next.AllowedHosts, spec.AllowedHosts) {
			t.Fatalf("unexpected SetEgress result for %s at revision %d", box.ID, box.Revision)
		}
		box = next
	}
	audit := auditLog{log, box.ID}
	probe := func(mode, host, decision string) {
		t.Helper()
		result, err := execProbe(ctx, s, mode)
		must(t, err)
		checkProbe(t, mode, result)
		audit.check(t, host, decision)
	}
	probe("deny", upstreamHost, "deny")
	set(probePolicy(t, n))
	probe("subdomain", "child."+upstreamHost, "deny")
	probe("reflect", upstreamHost, "inject")
	checkAuditFailure(t, ctx, s, n.audit)
	checkRevocation(t, ctx, s, func() {
		audit.check(t, upstreamHost, "inject")
		set(types.EgressSpec{})
	})
	probe("deny", upstreamHost, "deny")
	return box
}

// Force ENOSPC only on the private audit mount, then let the next
// successful write demonstrate recovery without a proxy restart.
func checkAuditFailure(t *testing.T, ctx context.Context, s *sdk.Session, audit string) {
	info, err := os.Stat(audit)
	must(t, err)
	f, err := os.OpenFile(audit, os.O_APPEND|os.O_WRONLY, 0)
	must(t, err)
	_, err = f.Write(make([]byte, 128<<10))
	must(t, f.Close())
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("audit mount did not fill: %v", err)
	}
	before := upstreamConnections.Load()
	result, err := execProbe(ctx, s, "full")
	must(t, err)
	if result.ExitCode != 0 || string(result.Stdout) != "BLOCKED\n" || upstreamConnections.Load() != before {
		t.Fatal("unaudited traffic was not blocked before dial")
	}
	must(t, os.Truncate(audit, info.Size()))
}

func execProbe(ctx context.Context, s *sdk.Session, mode string) (sdk.ExecResult, error) {
	return s.Exec(ctx, protocol.ExecRequest{
		Command: "/usr/bin/fixture",
		Args:    []string{mode},
	})
}

func checkRevocation(t *testing.T, ctx context.Context, s *sdk.Session, tighten func()) {
	t.Helper()
	done := make(chan struct{})
	var result sdk.ExecResult
	var err error
	go func() {
		defer close(done)
		result, err = execProbe(ctx, s, "live")
	}()
	var flow context.Context
	select {
	case flow = <-liveUpstream:
	case <-done:
		must(t, err)
		t.Fatalf("live fixture exited before reaching upstream (exit %d)", result.ExitCode)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if flow.Err() != nil {
		t.Fatal("upstream disconnected before policy tightening")
	}
	tighten()
	deadline := time.After(3 * time.Second)
	select {
	case <-flow.Done():
	case <-deadline:
		t.Fatal("upstream connection survived policy tightening")
	}
	select {
	case <-done:
		must(t, err)
		checkProbe(t, "live", result)
	case <-deadline:
		t.Fatal("guest still waiting on revoked flow")
	}
}

func checkProbe(t *testing.T, mode string, result sdk.ExecResult) {
	t.Helper()
	checkRedaction(t, result.Stdout)
	checkRedaction(t, result.Stderr)
	if result.TimedOut || result.ExitCode != 0 {
		t.Fatalf("fixture %s exited %d (timeout %t): %s", mode, result.ExitCode, result.TimedOut, result.Stderr)
	}
	out := string(result.Stdout)
	switch mode {
	case "reflect":
		if !bytes.Contains(result.Stdout, []byte("X-Reflection: header=[REDACTED]\r\n")) || !bytes.HasSuffix(result.Stdout, []byte("body=[REDACTED]")) {
			t.Fatal("missing scrubbed header or body")
		}
	case "live":
		if out != "CLOSED\n" {
			t.Fatal("guest did not observe connection closure")
		}
	default:
		if out != "DENIED\n" {
			t.Fatal("expected CONNECT denial")
		}
	}
}

func checkRedaction(t *testing.T, data []byte) {
	t.Helper()
	for _, value := range []string{headerSecret, tokenSecret} {
		if bytes.Contains(data, []byte(value)) {
			t.Fatal("plaintext credential in guest output or audit")
		}
	}
}

type auditLog struct {
	file    *os.File
	sandbox string
}

func (a auditLog) check(t *testing.T, host, decision string) {
	t.Helper()
	// Read only newly appended records, without polling for eventual delivery.
	scanner := bufio.NewScanner(a.file)
	found := false
	for scanner.Scan() {
		line := scanner.Bytes()
		checkRedaction(t, line)
		if bytes.Contains(line, []byte("TOKEN_SLOT")) || bytes.Contains(line, []byte("guest-value")) || bytes.Contains(line, []byte("?token=")) {
			t.Fatal("audit exposed request data")
		}
		var event struct {
			Namespace string
			Host      string
			Decision  string
			Protocol  string
			Reason    string
			SandboxID string `json:"sandbox_id"`
			Port      int
			RuleCount int      `json:"rule_count"`
			Headers   []string `json:"injected_headers"`
		}
		must(t, json.Unmarshal(line, &event))
		if event.Namespace != "tenant" || event.SandboxID != a.sandbox || event.Host != host {
			continue
		}
		if event.Protocol != "https" || event.Port != 443 || event.Decision != decision {
			t.Fatalf("unexpected audit destination or verdict for %s", host)
		}
		if decision == "deny" && event.Reason != "policy_denied" {
			t.Fatalf("unexpected denial: %s", event.Reason)
		}
		if decision == "inject" && (event.RuleCount != 2 || !slices.Equal(event.Headers, []string{"Authorization"})) {
			t.Fatalf("unexpected audit verdict for %s: %s (%s)", host, event.Decision, event.Reason)
		}
		found = true
	}
	must(t, scanner.Err())
	if !found {
		t.Fatalf("missing synchronous %s audit for %s", decision, host)
	}
}

func probePolicy(t *testing.T, n *node) types.EgressSpec {
	blob, err := sdk.SealSecretBundleForNamespace(n.status.EgressPublicKey, "tenant", types.SecretBundle{
		Rules: []types.SecretRule{
			{
				Host:   upstreamHost,
				Kind:   types.SecretInjectionHeader,
				Header: "Authorization",
				Value:  headerSecret,
			},
			{
				Host:        upstreamHost,
				Kind:        types.SecretInjectionPlaceholder,
				Placeholder: "TOKEN_SLOT",
				Value:       tokenSecret,
			},
		},
	})
	must(t, err)
	return types.EgressSpec{
		AllowedHosts: []string{upstreamHost},
		SealedBlob:   blob,
	}
}
