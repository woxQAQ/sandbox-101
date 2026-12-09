package component_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/host/guest"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/unixsock"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestProxySocketsHandoffAcrossClaimPauseResumeAndConfigure(t *testing.T) {
	requireNonRootEUID(t)
	ctx := context.Background()
	cp := openControlPlaneWithRealEgress(t, ctx)

	// Claim in proxy mode exercises PrepareProxySocket while sandbox='provisioning' and vm='creating'.
	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "proxy-claim", types.Command{
		Action:     types.ActionClaim,
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 300,
		Policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{"example.test"},
		},
	})
	if err != nil {
		t.Fatalf("proxy claim failed: %v", err)
	}
	sb := claimed.Sandbox
	vsock := guest.Socket(cp.Backend.Resources[sb.VMID])
	for _, suffix := range []string{"_2049", "_2050"} {
		info, err := os.Lstat(vsock + suffix)
		if err != nil {
			t.Fatalf("expected proxy portal %s%s: %v", vsock, suffix, err)
		}
		if info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
			t.Fatalf("unexpected proxy socket mode %v for %s%s", info.Mode(), vsock, suffix)
		}
	}

	// Pause -> Resume exercises PrepareProxySocket while sandbox='paused' and replacement vm='creating'.
	if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "proxy-pause", sb.ID); err != nil {
		t.Fatalf("proxy pause: %v", err)
	}
	resumed, err := cp.App.Sandbox.Resume(ctx, cp.Tenant, "proxy-resume", sb.ID)
	if err != nil {
		t.Fatalf("proxy resume failed: %v", err)
	}
	resumedVsock := guest.Socket(cp.Backend.Resources[resumed.VMID])
	if _, err := os.Lstat(resumedVsock + "_2049"); err != nil {
		t.Fatalf("resumed proxy socket missing: %v", err)
	}

	// Configure on a running sandbox exercises PrepareProxySocket while sandbox='running'.
	if _, err := cp.App.Sandbox.Configure(ctx, cp.Tenant, "proxy-configure", types.Command{
		Action:     types.ActionConfigure,
		SandboxID:  sb.ID,
		TTLSeconds: 300,
		Policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{"api.example.test"},
		},
	}); err != nil {
		t.Fatalf("proxy configure failed: %v", err)
	}
}

func TestProxySocketsHandoffOnRunningRollback(t *testing.T) {
	requireNonRootEUID(t)
	ctx := context.Background()
	cp := openControlPlaneWithRealEgress(t, ctx)

	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "proxy-rb-claim", types.Command{
		Action:     types.ActionClaim,
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 300,
		Policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{"example.test"},
		},
	})
	if err != nil {
		t.Fatalf("proxy claim failed: %v", err)
	}
	sb := claimed.Sandbox
	ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "proxy-rb-ckpt", types.Command{
		Action:    types.ActionCheckpoint,
		SandboxID: sb.ID,
	})
	if err != nil {
		t.Fatalf("proxy checkpoint failed: %v", err)
	}

	rolled, err := cp.App.Sandbox.Rollback(ctx, cp.Tenant, "proxy-rb", types.Command{
		Action:       types.ActionRollback,
		SandboxID:    sb.ID,
		CheckpointID: ckpt.ID,
	})
	if err != nil {
		t.Fatalf("proxy rollback on running sandbox failed: %v", err)
	}
	if rolled.VMID == "" || rolled.VMID == sb.VMID {
		t.Fatalf("expected new VM after rollback, old=%s new=%s", sb.VMID, rolled.VMID)
	}
	rolledVsock := guest.Socket(cp.Backend.Resources[rolled.VMID])
	for _, suffix := range []string{"_2049", "_2050"} {
		if _, err := os.Lstat(rolledVsock + suffix); err != nil {
			t.Fatalf("expected proxy portal %s%s after rollback: %v", rolledVsock, suffix, err)
		}
	}
}

func TestProxySocketsRejectsRoguePathForeignTenantAndTerminatedSandbox(t *testing.T) {
	requireNonRootEUID(t)
	ctx := context.Background()
	cp := openControlPlaneWithRealEgress(t, ctx)

	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "proxy-guard", types.Command{
		Action:     types.ActionClaim,
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 300,
		Policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{"example.test"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sb := claimed.Sandbox
	vsock := guest.Socket(cp.Backend.Resources[sb.VMID])
	ps := dataplane.NewProxySockets(ctx, cp.App.State, cp.Backend)
	validBinding := egress.Binding{
		SandboxID: sb.ID,
		TenantID:  cp.Tenant.TenantID,
		VSockPath: vsock,
	}

	if !ps.RecoverStaleSocket(validBinding, vsock+"_2049", nil) {
		t.Fatal("RecoverStaleSocket rejected valid owned proxy socket path")
	}
	if ps.RecoverStaleSocket(validBinding, vsock+"_9999", nil) {
		t.Fatal("RecoverStaleSocket accepted non-proxy socket suffix")
	}
	if ps.RecoverStaleSocket(egress.Binding{
		SandboxID: sb.ID,
		TenantID:  "foreign-tenant",
		VSockPath: vsock,
	}, vsock+"_2049", nil) {
		t.Fatal("RecoverStaleSocket accepted foreign tenant")
	}

	extraSocketPath := filepath.Join(filepath.Dir(vsock), "rogue.sock")
	extraLn, err := unixsock.Listen(extraSocketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = extraLn.Close()
	}()
	extraInfo, err := os.Lstat(extraSocketPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := ps.PrepareProxySocket(ctx, validBinding, extraSocketPath, extraInfo); !errors.Is(err, dataplane.ErrInvalid) {
		t.Fatalf("PrepareProxySocket on rogue path = %v, want ErrInvalid", err)
	}
	if err := ps.PrepareProxySocket(ctx, egress.Binding{
		SandboxID: sb.ID,
		TenantID:  "foreign-tenant",
		VSockPath: vsock,
	}, vsock+"_2049", extraInfo); !errors.Is(err, sandbox.ErrConflict) {
		t.Fatalf("PrepareProxySocket for foreign tenant = %v, want ErrConflict", err)
	}

	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "proxy-release", types.Command{
		Action:    types.ActionRelease,
		SandboxID: sb.ID,
	}); err != nil {
		t.Fatal(err)
	}
	if ps.RecoverStaleSocket(validBinding, vsock+"_2049", nil) {
		t.Fatal("RecoverStaleSocket accepted terminated sandbox")
	}
}

func TestProxySocketsForkInheritsPolicyAndQuarantinedSandboxRejected(t *testing.T) {
	requireNonRootEUID(t)
	ctx := context.Background()
	cp := openControlPlaneWithRealEgress(t, ctx)

	source, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "proxy-fork-source", types.Command{
		Action:     types.ActionClaim,
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 300,
		Policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{"example.test"},
		},
	})
	if err != nil {
		t.Fatalf("proxy fork source claim: %v", err)
	}
	forked, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "proxy-fork", types.Command{
		Action:    types.ActionFork,
		SandboxID: source.Sandbox.ID,
		Count:     1,
	})
	if err != nil {
		t.Fatalf("proxy fork inheriting proxy policy failed: %v", err)
	}
	if len(forked.Sandboxes) != 1 || forked.Sandboxes[0].Policy.Mode != types.PolicyModeProxy {
		t.Fatalf("fork did not inherit proxy policy: %+v", forked.Sandboxes)
	}
	if _, err := cp.App.Catalog.Get(ctx, auth.Principal{
		Root: true,
	}, forked.Sandboxes[0].ID); err != nil {
		t.Fatalf("unscoped root catalog get failed: %v", err)
	}

	if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE sandboxes SET state='quarantined', quarantine_reason='test' WHERE id=?`, forked.Sandboxes[0].ID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	ps := dataplane.NewProxySockets(ctx, cp.App.State, cp.Backend)
	forkedVsock := guest.Socket(cp.Backend.Resources[forked.Sandboxes[0].VMID])
	if ps.RecoverStaleSocket(egress.Binding{
		SandboxID: forked.Sandboxes[0].ID,
		TenantID:  cp.Tenant.TenantID,
		VSockPath: forkedVsock,
	}, forkedVsock+"_2049", nil) {
		t.Fatal("RecoverStaleSocket accepted quarantined sandbox")
	}
}

func TestProxyMITMPersistentPKISurvivesRestartAndIntermediateRotation(t *testing.T) {
	requireNonRootEUID(t)
	ctx := context.Background()

	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "upstream-ok")
	}))
	defer upstream.Close()
	upPool := x509.NewCertPool()
	upPool.AddCert(upstream.Certificate())

	egressOpt := func(opts *application.Options) {
		opts.Egress = nil
		opts.EgressFactory = func(callbacks application.EgressCallbacks) (application.Egress, string, error) {
			manager, err := egress.New(egress.Options{
				Authority: callbacks.Authority,
				Resolver:  staticResolver("93.184.216.34"),
				DialContext: func(dialCtx context.Context, network, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(dialCtx, network, upstream.Listener.Addr().String())
				},
				RootCAs: upPool,
				PrepareSocket: func(binding egress.Binding, path string, info os.FileInfo) error {
					prepareCtx, stop := context.WithTimeout(ctx, 3*time.Second)
					defer stop()
					return callbacks.PrepareProxySocket(prepareCtx, binding, path, info)
				},
				BindVerifiedDirect: callbacks.BindVerifiedDirect,
				RecoverStaleSocket: callbacks.RecoverStaleSocket,
				AuditRecord:        callbacks.Audit,
			})
			if err != nil {
				return nil, "", err
			}
			return manager, string(manager.CACertPEM()), nil
		}
	}

	cp := harness.OpenControlPlane(t, egressOpt)
	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "pki-restart-claim", types.Command{
		Action:     types.ActionClaim,
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 300,
		Policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{"example.com"},
		},
	})
	if err != nil {
		t.Fatalf("proxy claim failed: %v", err)
	}
	originalRootCA := cp.App.Options.CAPEM
	if originalRootCA == "" {
		t.Fatal("expected non-empty Root CA PEM")
	}
	vsock := guest.Socket(cp.Backend.Resources[claimed.Sandbox.VMID])

	// Build a single client trusting ONLY the original Root CA (simulating a
	// long-lived guest process or a base image with pre-baked Root CA).
	guestPool := x509.NewCertPool()
	if !guestPool.AppendCertsFromPEM([]byte(originalRootCA)) {
		t.Fatal("failed to parse initial Root CA PEM")
	}
	proxyURL, _ := url.Parse("http://proxy.invalid")
	guestClient := &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyURL(proxyURL),
			DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
				return unixsock.Dial(dialCtx, vsock+"_2049")
			},
			TLSClientConfig: &tls.Config{
				RootCAs:    guestPool,
				MinVersion: tls.VersionTLS12,
			},
			DisableKeepAlives: true,
		},
		Timeout: 5 * time.Second,
	}

	doRequest := func(label string) {
		t.Helper()
		resp, err := guestClient.Get("https://example.com/" + label)
		if err != nil {
			t.Fatalf("%s HTTPS through MITM proxy failed: %v", label, err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK || string(body) != "upstream-ok" {
			t.Fatalf("%s unexpected response: status=%d body=%q err=%v", label, resp.StatusCode, string(body), err)
		}
	}

	doRequest("before-restart")

	// Stop daemon (keeping VM alive), rotate the node Intermediate CA under the
	// same persisted Root CA, and restart daemon to adopt and rebind the VM.
	if err := cp.App.Close(ctx); err != nil {
		t.Fatal(err)
	}
	exported, err := application.ExportEgressRootCA(cp.StateDir, application.EgressPKIOptions{})
	if err != nil || string(exported) != originalRootCA {
		t.Fatalf("ExportEgressRootCA mismatch: err=%v", err)
	}
	if _, err := application.RotateEgressIntermediateCA(cp.StateDir); err != nil {
		t.Fatalf("RotateEgressIntermediateCA failed: %v", err)
	}

	cp.Reopen(t, egressOpt)
	if cp.App.Options.CAPEM != originalRootCA {
		t.Fatal("Root CA changed across daemon restart and intermediate rotation")
	}
	doRequest("after-restart-and-intermediate-rotation")
}

func TestOfflineRootCAExternalPKIOptions(t *testing.T) {
	requireNonRootEUID(t)
	ctx := context.Background()
	now := time.Now()

	rootCert, rootKey, err := egress.GenerateRootCA(now)
	if err != nil {
		t.Fatal(err)
	}
	interCert, interKey, err := egress.IssueIntermediateCA(rootCert, rootKey, now)
	if err != nil {
		t.Fatal(err)
	}
	pkiDir := t.TempDir()
	rootPath := filepath.Join(pkiDir, "root.crt")
	interCertPath := filepath.Join(pkiDir, "intermediate.crt")
	interKeyPath := filepath.Join(pkiDir, "intermediate.key")
	if err := os.WriteFile(rootPath, rootCert, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(interCertPath, interCert, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(interKeyPath, interKey, 0o600); err != nil {
		t.Fatal(err)
	}
	// rootKey is never written to disk (offline Root CA).
	pkiOpts := application.EgressPKIOptions{
		RootCertPath:         rootPath,
		IntermediateCertPath: interCertPath,
		IntermediateKeyPath:  interKeyPath,
	}

	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.Egress = nil
		opts.EgressPKI = pkiOpts
		opts.EgressFactory = func(callbacks application.EgressCallbacks) (application.Egress, string, error) {
			manager, err := egress.New(egress.Options{
				Authority: callbacks.Authority,
				PrepareSocket: func(binding egress.Binding, path string, info os.FileInfo) error {
					prepareCtx, stop := context.WithTimeout(ctx, 3*time.Second)
					defer stop()
					return callbacks.PrepareProxySocket(prepareCtx, binding, path, info)
				},
				BindVerifiedDirect: callbacks.BindVerifiedDirect,
				RecoverStaleSocket: callbacks.RecoverStaleSocket,
				AuditRecord:        callbacks.Audit,
			})
			if err != nil {
				return nil, "", err
			}
			return manager, string(manager.CACertPEM()), nil
		}
	})
	if cp.App.Options.CAPEM != string(rootCert) {
		t.Fatal("external offline Root CA was not loaded")
	}
	// Managed credentials/pki must remain untouched when external PKI is configured.
	if _, err := os.Stat(filepath.Join(cp.StateDir, "credentials", "pki")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("external PKI unexpectedly created credentials/pki: %v", err)
	}
	// Permissive intermediate key must fail closed.
	if err := os.Chmod(interKeyPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := application.ExportEgressRootCA(cp.StateDir, pkiOpts); err == nil {
		t.Fatal("accepted mode 0644 external intermediate private key")
	}
}

type staticResolver string

func (r staticResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr(string(r))}, nil
}

func requireNonRootEUID(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("proxy socket handoff test requires non-root euid to exercise non-root VMM peer ownership")
	}
}

func openControlPlaneWithRealEgress(t *testing.T, ctx context.Context) *harness.ControlPlane {
	t.Helper()
	return harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.Egress = nil
		opts.EgressFactory = func(callbacks application.EgressCallbacks) (application.Egress, string, error) {
			manager, err := egress.New(egress.Options{
				Authority: callbacks.Authority,
				PrepareSocket: func(binding egress.Binding, path string, info os.FileInfo) error {
					prepareCtx, stop := context.WithTimeout(ctx, 3*time.Second)
					defer stop()
					return callbacks.PrepareProxySocket(prepareCtx, binding, path, info)
				},
				BindVerifiedDirect: callbacks.BindVerifiedDirect,
				RecoverStaleSocket: callbacks.RecoverStaleSocket,
				AuditRecord:        callbacks.Audit,
			})
			if err != nil {
				return nil, "", err
			}
			return manager, string(manager.CACertPEM()), nil
		}
	})
}
