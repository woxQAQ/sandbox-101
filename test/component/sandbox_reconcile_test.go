package component_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/tenant"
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

func TestStartupReconciliationAdoptsLiveFailsDeadAndPreservesUnknown(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()

	liveSB := claimNoneSandbox(t, cp, cp.Tenant, "")
	deadSB := claimNoneSandbox(t, cp, cp.Tenant, "")

	// Simulate deadSB's VMM exiting while daemon was down.
	cp.Backend.Mu.Lock()
	cp.Backend.Observations[deadSB.VMID] = hosttypes.Observation{}
	cp.Backend.Mu.Unlock()

	cp.Reopen(t, nil)

	liveAfter, err := cp.App.Catalog.Get(ctx, cp.Tenant, liveSB.ID)
	if err != nil || liveAfter.State != types.StateRunning {
		t.Fatalf("live sandbox after restart = %+v, %v", liveAfter, err)
	}
	deadAfter, err := cp.App.Catalog.Get(ctx, cp.Tenant, deadSB.ID)
	if err != nil || deadAfter.State != types.StateFailed {
		t.Fatalf("dead sandbox after restart = %+v, %v", deadAfter, err)
	}

	// StatusUncertain preserves VM without killing or deleting its directory.
	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = errs.NewUncertain("test.inspect.uncertain")
	cp.Backend.Mu.Unlock()
	cp.Reopen(t, nil)
	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = nil
	cp.Backend.Mu.Unlock()

	unknownAfter, err := cp.App.Catalog.Get(ctx, cp.Tenant, liveSB.ID)
	if err != nil || unknownAfter.State != types.StateRunning {
		t.Fatalf("ErrUnknown startup unexpectedly altered sandbox: %+v, %v", unknownAfter, err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "vms", liveSB.VMID)); err != nil {
		t.Fatalf("ErrUnknown startup deleted VM directory: %v", err)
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
	if delivery.Sandbox.State != types.StateRunning {
		t.Fatalf("claim %s state = %q, want running", key, delivery.Sandbox.State)
	}
	return delivery.Sandbox
}

func TestQuarantineListInspectPurgeAndCapacityReclamation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := harness.OpenControlPlane(t, nil)

	baseline, err := sandbox.HostUsage(ctx, cp.DB)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Corrupt vms.network_policy so ReconcileStartup quarantines both VM and sandbox.
	sb := claimNoneSandbox(t, cp, cp.Tenant, "q-corrupt-vm")
	vmDir := filepath.Join(cp.StateDir, "vms", sb.VMID)
	if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE vms SET network_policy=? WHERE id=?`, []byte("{corrupt"), sb.VMID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	app := cp.Reopen(t, nil)

	status, err := app.Node.Status(cp.Root)
	if err != nil || status.QuarantinedSandboxes != 1 || status.QuarantinedVMs != 1 {
		t.Fatalf("Node.Status = %+v, %v; want quarantined sandboxes=1 vms=1", status, err)
	}

	// Non-root callers are rejected.
	if _, err := app.Sandbox.ManageQuarantine(ctx, cp.Tenant, types.QuarantineOptions{
		Op: types.QuarantineOpList,
	}); !errors.Is(err, auth.ErrForbidden) {
		t.Fatalf("tenant ManageQuarantine = %v, want auth.ErrForbidden", err)
	}

	// List reports both quarantined sandbox and VM with metadata_error on the VM.
	listed, err := app.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op: types.QuarantineOpList,
	})
	if err != nil || len(listed.Items) != 2 {
		t.Fatalf("quarantine list = %+v, %v; want 2 items", listed, err)
	}

	// Inspect surfaces host liveness and corrupted VM metadata diagnostics.
	inspected, err := app.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:   types.QuarantineOpInspect,
		Kind: types.QuarantineKindVM,
		ID:   sb.VMID,
	})
	if err != nil || inspected.Item == nil || inspected.Item.Host == nil {
		t.Fatalf("quarantine inspect vm = %+v, %v", inspected, err)
	}
	if !inspected.Item.Host.ProcessAlive || !inspected.Item.Host.DirectoryExists || inspected.Item.MetadataError == "" {
		t.Fatalf("unexpected inspected vm diagnostics: %+v host=%+v", inspected.Item, inspected.Item.Host)
	}

	// Live VMM refuses non-forced purge with ErrConflict, preserving state.
	if _, err := app.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:    types.QuarantineOpPurge,
		Kind:  types.QuarantineKindVM,
		ID:    sb.VMID,
		Force: false,
	}); !errors.Is(err, hosttypes.ErrConflict) {
		t.Fatalf("non-forced purge of live quarantined vm = %v, want hosttypes.ErrConflict", err)
	}
	if _, err := os.Stat(vmDir); err != nil {
		t.Fatalf("non-forced purge removed live vm directory: %v", err)
	}

	// Forced purge succeeds even while node is draining, removes VM + terminates sandbox,
	// and reclaims host capacity.
	if err := app.Node.Drain(cp.Root); err != nil {
		t.Fatal(err)
	}
	purged, err := app.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:    types.QuarantineOpPurge,
		Kind:  types.QuarantineKindVM,
		ID:    sb.VMID,
		Force: true,
	})
	if err != nil || purged.Purged == nil {
		t.Fatalf("forced purge vm = %+v, %v", purged, err)
	}
	if purged.Purged.TerminatedSandboxID != sb.ID || len(purged.Purged.RemovedVMIDs) != 1 || purged.Purged.RemovedVMIDs[0] != sb.VMID {
		t.Fatalf("unexpected purge result: %+v", purged.Purged)
	}
	if purged.Purged.ReleasedMemoryMiB <= 0 || purged.Purged.ReleasedVCPUs <= 0 || purged.Purged.ReleasedBytes <= 0 {
		t.Fatalf("expected positive released capacity, got %+v", purged.Purged)
	}
	if _, err := os.Stat(vmDir); !os.IsNotExist(err) {
		t.Fatalf("expected purged vm directory removed, stat err = %v", err)
	}
	afterUsage, err := sandbox.HostUsage(ctx, cp.DB)
	if err != nil {
		t.Fatal(err)
	}
	if afterUsage != baseline {
		t.Fatalf("host usage after purge = %+v, want baseline %+v", afterUsage, baseline)
	}
	afterStatus, err := app.Node.Status(cp.Root)
	if err != nil || afterStatus.QuarantinedSandboxes != 0 || afterStatus.QuarantinedVMs != 0 {
		t.Fatalf("Node.Status after purge = %+v, %v; want zero quarantined counts", afterStatus, err)
	}
}

func TestQuarantinePurgeSandboxWithBrokenInspectAndOrphanBuildVM(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := harness.OpenControlPlane(t, nil)

	baseline, err := sandbox.HostUsage(ctx, cp.DB)
	if err != nil {
		t.Fatal(err)
	}

	healthy := claimNoneSandbox(t, cp, cp.Tenant, "healthy")
	bad := claimNoneSandbox(t, cp, cp.Tenant, "bad-inspect")

	// Simulate dead VMM whose process receipt fails Inspect permanently.
	cp.Backend.Mu.Lock()
	cp.Backend.Observations[bad.VMID] = hosttypes.Observation{
		Alive: false,
	}
	cp.Backend.Mu.Unlock()
	cp.Backend.Before = func(op string, r hosttypes.Resource) error {
		if op == "inspect" && r.VMID == bad.VMID {
			return errors.New("corrupt process receipt")
		}
		return nil
	}

	app := cp.Reopen(t, nil)

	// Healthy sandbox/VM cannot be inspected or purged via quarantine management.
	if _, err := app.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:   types.QuarantineOpPurge,
		Kind: types.QuarantineKindSandbox,
		ID:   healthy.ID,
	}); !errors.Is(err, sandbox.ErrConflict) {
		t.Fatalf("purge healthy sandbox = %v, want sandbox.ErrConflict", err)
	}

	// Non-forced purge of quarantined sandbox succeeds because host confirms VM is dead,
	// even though normal Inspect permanently errors.
	purged, err := app.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:    types.QuarantineOpPurge,
		Kind:  types.QuarantineKindSandbox,
		ID:    bad.ID,
		Force: false,
	})
	if err != nil || purged.Purged == nil || purged.Purged.TerminatedSandboxID != bad.ID {
		t.Fatalf("purge quarantined sandbox = %+v, %v", purged, err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "vms", bad.VMID)); !os.IsNotExist(err) {
		t.Fatalf("expected bad vm directory removed, err = %v", err)
	}

	// Seed an orphaned quarantined build VM (sandbox_id='') holding tenant quota and host capacity.
	orphanVMID := "vm-orphan-build"
	orphanDir := filepath.Join(cp.StateDir, "vms", orphanVMID)
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
INSERT INTO vms(
  id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
) VALUES(
  ?, 99, 'tenant', '', '', 'build', 'quarantined',
  1, 'run-orphan', ?, ?, 1, 128, 64,
  134217728, 192, 1, '', '', '', 'none', NULL, 'startup vm inspection failed', '2026-01-01T00:00:00Z'
)`, orphanVMID, orphanDir, harness.DefaultImage)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	usageBefore, err := tenant.CurrentUsage(ctx, cp.DB, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if usageBefore.Slots != 2 {
		t.Fatalf("tenant slots before orphan build purge = %d, want 2 (1 healthy + 1 orphan build)", usageBefore.Slots)
	}
	if _, err := app.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:   types.QuarantineOpPurge,
		Kind: types.QuarantineKindVM,
		ID:   orphanVMID,
	}); err != nil {
		t.Fatalf("purge orphan build vm = %v", err)
	}
	usageAfter, err := tenant.CurrentUsage(ctx, cp.DB, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if usageAfter.Slots != 1 {
		t.Fatalf("tenant slots after orphan build purge = %d, want 1", usageAfter.Slots)
	}

	// Release healthy sandbox and verify total host usage returns cleanly to baseline.
	cp.Backend.Before = nil
	if _, err := app.Sandbox.Release(ctx, cp.Tenant, "rel-healthy", types.Command{
		Action:    types.ActionRelease,
		SandboxID: healthy.ID,
	}); err != nil {
		t.Fatal(err)
	}
	finalUsage, err := sandbox.HostUsage(ctx, cp.DB)
	if err != nil {
		t.Fatal(err)
	}
	if finalUsage != baseline {
		t.Fatalf("final host usage = %+v, want baseline %+v", finalUsage, baseline)
	}
}

func TestReleaseDoesNotLeakCorruptedVMRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := harness.OpenControlPlane(t, nil)

	baseline, err := sandbox.HostUsage(ctx, cp.DB)
	if err != nil {
		t.Fatal(err)
	}

	sb := claimNoneSandbox(t, cp, cp.Tenant, "release-corrupt-vm")
	if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE vms SET network_policy=? WHERE id=?`, []byte("{bad-json"), sb.VMID)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	app := cp.Reopen(t, nil)
	released, err := app.Sandbox.Release(ctx, cp.Root, "release-corrupt", types.Command{
		Action:    types.ActionRelease,
		SandboxID: sb.ID,
	})
	if err != nil || released.State != types.StateTerminated {
		t.Fatalf("release sandbox with corrupt vm metadata = %+v, %v", released, err)
	}

	// Corrupted VM row must have been marked deleting and cleaned up rather than leaked.
	afterUsage, err := sandbox.HostUsage(ctx, cp.DB)
	if err != nil {
		t.Fatal(err)
	}
	if afterUsage != baseline {
		t.Fatalf("host usage after releasing corrupt-vm sandbox = %+v, want baseline %+v", afterUsage, baseline)
	}
}

func TestQuarantineMultiVMInspectAndNonDestructiveConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := harness.OpenControlPlane(t, nil)

	sb := claimNoneSandbox(t, cp, cp.Tenant, "multi-vm-quarantine")
	// Add a second dead historical quarantined VM attached to the same sandbox,
	// with a lexicographically smaller ID so it would be visited first.
	deadVMID := "000-vm-dead-history"
	deadDir := filepath.Join(cp.StateDir, "vms", deadVMID)
	if err := os.MkdirAll(deadDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE sandboxes SET state='quarantined', quarantine_reason='test' WHERE id=?`, sb.ID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE vms SET state='quarantined', quarantine_reason='test' WHERE id=?`, sb.VMID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `
INSERT INTO vms(
  id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
) VALUES(
  ?, 98, 'tenant', ?, '', 'sandbox', 'quarantined',
  1, 'run-old', ?, ?, 1, 128, 64,
  134217728, 192, 1, '', '', '', 'none', NULL, 'older failure', '2026-01-01T00:00:00Z'
)`, deadVMID, sb.ID, deadDir, harness.DefaultImage)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	cp.Backend.Mu.Lock()
	cp.Backend.Observations[deadVMID] = hosttypes.Observation{Alive: false}
	cp.Backend.Observations[sb.VMID] = hosttypes.Observation{Alive: true, PID: 4242}
	cp.Backend.Mu.Unlock()

	// Point sb.vm_id to the dead VM so live VM is only discoverable through extra quarantined VMs.
	if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE sandboxes SET vm_id=? WHERE id=?`, deadVMID, sb.ID)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Inspecting the sandbox must aggregate host state across all associated VMs.
	inspected, err := cp.App.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:   types.QuarantineOpInspect,
		Kind: types.QuarantineKindSandbox,
		ID:   sb.ID,
	})
	if err != nil || inspected.Item == nil || inspected.Item.Host == nil {
		t.Fatalf("inspect multi-vm quarantined sandbox = %+v, %v", inspected, err)
	}
	if !inspected.Item.Host.ProcessAlive || len(inspected.Item.Host.LivePIDs) != 1 || inspected.Item.Host.LivePIDs[0] != 4242 {
		t.Fatalf("expected aggregated live pid 4242 from secondary quarantined VM, got %+v", inspected.Item.Host)
	}

	// force=false must fail with ErrConflict before deleting deadVMID's directory.
	if _, err := cp.App.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:    types.QuarantineOpPurge,
		Kind:  types.QuarantineKindSandbox,
		ID:    sb.ID,
		Force: false,
	}); !errors.Is(err, hosttypes.ErrConflict) {
		t.Fatalf("purge live multi-vm sandbox force=false = %v, want hosttypes.ErrConflict", err)
	}
	if _, err := os.Stat(deadDir); err != nil {
		t.Fatalf("expected dead sibling VM directory preserved on failed force=false purge, stat err = %v", err)
	}

	// force=true purges both VMs cleanly.
	purged, err := cp.App.Sandbox.ManageQuarantine(ctx, cp.Root, types.QuarantineOptions{
		Op:    types.QuarantineOpPurge,
		Kind:  types.QuarantineKindSandbox,
		ID:    sb.ID,
		Force: true,
	})
	if err != nil || purged.Purged == nil || len(purged.Purged.RemovedVMIDs) != 2 {
		t.Fatalf("purge multi-vm sandbox force=true = %+v, %v", purged, err)
	}
	if _, err := os.Stat(deadDir); !os.IsNotExist(err) {
		t.Fatalf("expected dead VM directory removed after force purge, stat err = %v", err)
	}
}
