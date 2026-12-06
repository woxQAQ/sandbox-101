package component_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/dataplane"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/guest"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/unixsock"
	"github.com/woxQAQ/haven/test/harness"
	"github.com/woxQAQ/haven/types"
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
	if err := ps.PrepareProxySocket(ctx, validBinding, extraSocketPath, extraInfo); !errors.Is(err, errs.ErrInvalid) {
		t.Fatalf("PrepareProxySocket on rogue path = %v, want ErrInvalid", err)
	}
	if err := ps.PrepareProxySocket(ctx, egress.Binding{
		SandboxID: sb.ID,
		TenantID:  "foreign-tenant",
		VSockPath: vsock,
	}, vsock+"_2049", extraInfo); !errors.Is(err, errs.ErrConflict) {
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
	if _, err := cp.App.Catalog.Get(ctx, auth.Principal{Root: true}, forked.Sandboxes[0].ID); err != nil {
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
