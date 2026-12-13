package component_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/audit"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/egress/proxy"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/test/fake"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestSiloDrainPreservesReplayAndRunningAdmission(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()
	cmd := types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}

	original, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "before-drain", cmd)
	if err != nil {
		t.Fatal(err)
	}

	for _, denied := range []auth.Principal{
		cp.Tenant,
		{
			Root:      true,
			SandboxID: original.Sandbox.ID,
		},
	} {
		if err := cp.App.Node.Drain(denied); !errors.Is(err, auth.ErrForbidden) {
			t.Fatalf("unauthorized drain returned %v, want auth.ErrForbidden", err)
		}
	}

	status, err := cp.App.Node.Status(cp.Root)
	if err != nil || status.Draining {
		t.Fatalf("rejected drain changed status: %+v, %v", status, err)
	}
	if err := cp.App.Node.Drain(cp.Root); err != nil {
		t.Fatal(err)
	}
	status, err = cp.App.Node.Status(cp.Root)
	if err != nil || !status.Draining {
		t.Fatalf("draining status not reflected: %+v, %v", status, err)
	}

	replayed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "before-drain", cmd)
	if err != nil || replayed.Sandbox.ID != original.Sandbox.ID || replayed.Token != original.Token {
		t.Fatalf("drain broke idempotent replay: %+v vs %+v, %v", replayed, original, err)
	}

	if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "after-drain", cmd); !errors.Is(err, syncx.ErrDraining) {
		t.Fatalf("draining node admitted new claim: %v", err)
	}

	running, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, original.Sandbox.ID)
	if err != nil || running.ID != original.Sandbox.ID || running.State != types.StateRunning {
		t.Fatalf("drain revoked existing running sandbox: %+v, %v", running, err)
	}
}

func TestSiloShutdownBackendDeadlineRetainsWriterLock(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var closer *blockingCloseBackend
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		closer = &blockingCloseBackend{
			Backend: fake.NewBackend(),
			Entered: make(chan struct{}),
			Release: release,
		}
		opts.Backend = closer
	})
	var unblock sync.Once
	t.Cleanup(func() {
		unblock.Do(func() {
			close(release)
		})
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- cp.App.Close(ctx)
	}()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("backend close did not honor caller deadline: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("backend close blocked beyond deadline")
	}
	select {
	case <-closer.Entered:
	case <-time.After(time.Second):
		t.Fatal("backend finalization did not start")
	}
	if other, err := sqlite.Open(cp.StateDir, false); !errors.Is(err, store.ErrConflict) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("blocked backend finalization released writer lock: %v", err)
	}
	unblock.Do(func() {
		close(release)
	})
	if err := cp.App.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	state, err := sqlite.Open(cp.StateDir, false)
	if err != nil {
		t.Fatalf("completed finalization did not release writer lock: %v", err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSiloRealEgressUsesOwnedCallbacks(t *testing.T) {
	t.Parallel()
	var auditRecord func(egress.AuditEvent) error
	var configured proxy.Options
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.Egress = nil
		opts.EnableEgress = true
		opts.ConfigureEgress = func(egOpts *proxy.Options) {
			configured = *egOpts
			auditRecord = egOpts.AuditRecord
			if err := auditRecord(egress.AuditEvent{
				Action: "egress-init",
			}); err != nil {
				t.Errorf("initial egress audit failed: %v", err)
			}
		}
	})
	if configured.Authority == nil || configured.AuditRecord == nil || configured.PrepareSocket == nil || configured.RecoverStaleSocket == nil {
		t.Fatalf("real egress missing default host wiring: %+v", configured)
	}
	ctx := context.Background()
	raw, err := os.ReadFile(filepath.Join(cp.StateDir, "audit", audit.ActiveName))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	var first egress.AuditEvent
	if len(lines) != 1 || json.Unmarshal([]byte(lines[0]), &first) != nil || first.Action != "egress-init" {
		t.Fatalf("egress callback did not commit its audit before startup: %q", string(raw))
	}
	if err := auditRecord(egress.AuditEvent{
		Action: "egress-bound",
	}); err != nil {
		t.Fatal(err)
	}
	if err := cp.App.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := auditRecord(egress.AuditEvent{
		Action: "egress-closed",
	}); !errors.Is(err, syncx.ErrClosing) {
		t.Fatalf("retained callback bypassed closing barrier: %v", err)
	}
	if _, _, err := application.InspectStateReport(ctx, cp.StateDir, cp.StateDir); err != nil {
		t.Fatalf("egress audit did not preserve authenticated store: %v", err)
	}
}

func TestApplicationRejectsConflictingEgressOptions(t *testing.T) {
	t.Parallel()
	base := func() application.Options {
		return application.Options{
			StateDir:     t.TempDir(),
			Initialize:   true,
			Backend:      fake.NewBackend(),
			MaxMemoryMiB: 1024,
			MaxVCPUs:     4,
			SafetyBytes:  1,
		}
	}
	cases := []struct {
		name string
		mod  func(*application.Options)
	}{
		{
			name: "egress_and_enable",
			mod: func(o *application.Options) {
				o.Egress = fake.NewEgress()
				o.EnableEgress = true
			},
		},
		{
			name: "configure_without_enable",
			mod: func(o *application.Options) {
				o.ConfigureEgress = func(*proxy.Options) {}
			},
		},
		{
			name: "egress_and_configure",
			mod: func(o *application.Options) {
				o.Egress = fake.NewEgress()
				o.ConfigureEgress = func(*proxy.Options) {}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := base()
			tc.mod(&opts)
			app, err := application.Open(opts)
			if !errors.Is(err, application.ErrInvalid) {
				if app != nil {
					_ = app.Close(context.Background())
				}
				t.Fatalf("Open(%s) = %v, want application.ErrInvalid", tc.name, err)
			}
		})
	}
}

type blockingCloseBackend struct {
	*fake.Backend

	Entered chan struct{}
	Release <-chan struct{}
}

func (b *blockingCloseBackend) Close() error {
	close(b.Entered)
	<-b.Release
	return nil
}
