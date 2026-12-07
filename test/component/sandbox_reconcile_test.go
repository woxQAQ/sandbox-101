package component_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestStartupQuarantineIsolatesCorruptedObjectsWithoutBlockingOtherTenants(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		corrupt func(t *testing.T, cp *harness.ControlPlane, sb types.Sandbox)
	}{
		{
			name: "hard-inspect-error",
			corrupt: func(_ *testing.T, cp *harness.ControlPlane, sb types.Sandbox) {
				cp.Backend.Before = func(op string, r hosttypes.Resource) error {
					if op == "inspect" && r.VMID == sb.VMID {
						return errors.New("corrupted runtime state")
					}
					return nil
				}
			},
		},
		{
			name: "corrupt-settings-json",
			corrupt: func(t *testing.T, cp *harness.ControlPlane, sb types.Sandbox) {
				if err := store.WithWriteTx(context.Background(), cp.DB, func(tx *sql.Tx) error {
					_, err := tx.ExecContext(context.Background(), `UPDATE sandboxes SET settings=? WHERE id=?`, []byte("{corrupt"), sb.ID)
					return err
				}); err != nil {
					t.Fatal(err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			cp := harness.OpenControlPlane(t, nil)

			tenantB := auth.Principal{
				TenantID: "tenant-b",
			}
			seedSecondTenant(t, cp, tenantB.TenantID, "test-tenant-b-token-0123456789abcdef")

			bad := claimNoneSandbox(t, cp, cp.Tenant, "bad")
			healthy := claimNoneSandbox(t, cp, tenantB, "healthy-b")
			tc.corrupt(t, cp, bad)

			// Daemon restart + ReconcileStartup must succeed and quarantine only the bad object.
			app := cp.Reopen(t, nil)
			if err := app.Reconcile.Startup(ctx); err != nil {
				t.Fatalf("startup reconciliation blocked by single bad object: %v", err)
			}
			cp.Backend.Before = nil

			view, err := app.Catalog.Get(ctx, cp.Tenant, bad.ID)
			if err != nil {
				t.Fatalf("get quarantined sandbox %s: %v", bad.ID, err)
			}
			if view.State != types.StateQuarantined || view.QuarantineReason == "" {
				t.Fatalf("sandbox %s = state %q reason %q, want quarantined", bad.ID, view.State, view.QuarantineReason)
			}
			if strings.Contains(view.QuarantineReason, "corrupted runtime state") || strings.Contains(view.QuarantineReason, "invalid character") {
				t.Fatalf("quarantine_reason leaked raw internal diagnostic: %q", view.QuarantineReason)
			}
			if strings.Contains(view.LastError, "corrupted runtime state") || strings.Contains(view.LastError, "invalid character") {
				t.Fatalf("last_error leaked raw internal diagnostic: %q", view.LastError)
			}
			if _, err := app.Dataplane.AdmitData(ctx, cp.Tenant, bad.ID); !errors.Is(err, dataplane.ErrConflict) {
				t.Fatalf("AdmitData on quarantined = %v, want dataplane.ErrConflict", err)
			}
			if _, err := app.Sandbox.Pause(ctx, cp.Tenant, "pause", bad.ID); !errors.Is(err, sandbox.ErrConflict) {
				t.Fatalf("Pause on quarantined = %v, want sandbox.ErrConflict", err)
			}
			if _, err := app.Sandbox.Configure(ctx, cp.Tenant, "cfg", types.Command{
				Action:     types.ActionConfigure,
				SandboxID:  bad.ID,
				TTLSeconds: 60,
				Policy: types.Policy{
					Mode: types.PolicyModeNone,
				},
			}); !errors.Is(err, sandbox.ErrConflict) {
				t.Fatalf("Configure on quarantined = %v, want sandbox.ErrConflict", err)
			}
			if _, err := app.Sandbox.Fork(ctx, cp.Tenant, "fork", types.Command{
				Action:    types.ActionFork,
				SandboxID: bad.ID,
				Count:     1,
			}); !errors.Is(err, sandbox.ErrConflict) {
				t.Fatalf("Fork on quarantined = %v, want sandbox.ErrConflict", err)
			}

			// Root listing succeeds even when settings JSON on the quarantined row is corrupt.
			listed, err := app.Catalog.List(ctx, cp.Root)
			if err != nil || len(listed) != 2 {
				t.Fatalf("root catalog list = %d, %v; want 2 sandboxes", len(listed), err)
			}

			// Healthy tenant-b sandbox was adopted and tenant-b can claim new sandboxes.
			if _, err := app.Dataplane.AdmitData(ctx, tenantB, healthy.ID); err != nil {
				t.Fatalf("healthy tenant-b sandbox impacted by quarantine: %v", err)
			}
			freshB := claimNoneSandbox(t, cp, tenantB, "fresh-b")
			if freshB.State != types.StateRunning {
				t.Fatalf("tenant-b new claim state = %q, want running", freshB.State)
			}

			// Operator can still release quarantined sandbox cleanly.
			released, err := app.Sandbox.Release(ctx, cp.Root, "release", types.Command{
				Action:    types.ActionRelease,
				SandboxID: bad.ID,
			})
			if err != nil || released.State != types.StateTerminated {
				t.Fatalf("release quarantined = %+v, %v", released, err)
			}
		})
	}
}

func TestStartupReconciliationPreservesTemporaryInspectFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := harness.OpenControlPlane(t, nil)

	sb := claimNoneSandbox(t, cp, cp.Tenant, "temp-inspect")

	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = errs.Temporary(errors.New("transient vmm api timeout"), "ch.inspect.vm_info")
	cp.Backend.Mu.Unlock()

	app := cp.Reopen(t, nil)

	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = nil
	cp.Backend.Mu.Unlock()

	view, err := app.Catalog.Get(ctx, cp.Tenant, sb.ID)
	if err != nil {
		t.Fatalf("get sandbox after temporary inspect failure: %v", err)
	}
	if view.State != types.StateRunning {
		t.Fatalf("temporary inspect failure altered sandbox state to %q (reason=%q), want running", view.State, view.QuarantineReason)
	}
}

func claimNoneSandbox(t *testing.T, cp *harness.ControlPlane, principal auth.Principal, key string) types.Sandbox {
	t.Helper()
	delivery, err := cp.App.Sandbox.Claim(context.Background(), principal, key, types.Command{
		Action:     types.ActionClaim,
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 300,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatalf("claim %s: %v", key, err)
	}
	return delivery.Sandbox
}
