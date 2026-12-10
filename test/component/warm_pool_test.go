package component_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/test/fake"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/test/oci"
	"github.com/woxQAQ/silo/types"
)

func createSecondaryTenant(t *testing.T, cp *harness.ControlPlane, id string) auth.Principal {
	t.Helper()
	if _, err := cp.App.Tenants.PutTenant(context.Background(), cp.Root, types.Tenant{
		ID:            id,
		Token:         id + "-token-0123456789abcdef0123456789",
		MaxSandboxes:  16,
		MaxStorageMiB: 8192,
	}); err != nil {
		t.Fatal(err)
	}
	return auth.Principal{
		TenantID: id,
	}
}

func TestWarmPoolBuildsOneTimeGoldenAndRefills(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()
	tenantB := createSecondaryTenant(t, cp, "tenant-b")

	shapeA := harness.DefaultShape
	shapeB := types.Shape{
		VCPUs:     2,
		MemoryMiB: 256,
		DiskMiB:   64,
	}
	shapeC := types.Shape{
		VCPUs:     1,
		MemoryMiB: 256,
		DiskMiB:   64,
	}

	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:  shapeA,
			Image:  harness.DefaultImage,
			Target: 2,
		},
		{
			Shape:  shapeB,
			Image:  harness.DefaultImage,
			Target: 1,
		},
	})

	// First MaintainWarmPool builds one public golden snapshot per (image, shape)
	// key (2 build VMs) and refills 2+1 warm VMs (total 5 launches).
	launchesBefore := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launchesBefore; got != 5 {
		t.Fatalf("first MaintainWarmPool launches = %d, want 5 (2 one-time golden builds + 3 warm clones)", got)
	}

	var goldenCount int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE tenant_id='' AND source_sandbox_id='' AND state='ready' AND published=1`).Scan(&goldenCount); err != nil {
		t.Fatal(err)
	}
	if goldenCount != 2 {
		t.Fatalf("public golden snapshots = %d, want 2", goldenCount)
	}

	// Both tenants can list/get the public golden snapshots, but neither can delete them.
	listB, err := cp.App.Catalog.Checkpoints(ctx, tenantB)
	if err != nil {
		t.Fatal(err)
	}
	if len(listB) != 2 {
		t.Fatalf("tenant B Checkpoints() = %d, want 2 public goldens", len(listB))
	}
	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, tenantB, "del-golden-b", listB[0].ID); !errors.Is(err, auth.ErrNotVisible) {
		t.Fatalf("tenant B DeleteCheckpoint(public golden) = %v, want auth.ErrNotVisible", err)
	}

	// Tenant B cold-starts (Image + ShapeA) -> hits shapeA warm VM without launching.
	launchesBeforeClaim := cp.Backend.Count("launch")
	warmCold, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-warm-hit", types.Command{
		Image:      harness.DefaultImage,
		Shape:      shapeA,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if warmCold.Sandbox.ProvisionSource != "warm" {
		t.Fatalf("cold claim ProvisionSource = %q, want warm", warmCold.Sandbox.ProvisionSource)
	}
	if cp.Backend.Count("launch") != launchesBeforeClaim {
		t.Fatal("warm-hit cold claim unexpectedly launched a fresh VM")
	}
	var claimedTenantID string
	if err := cp.DB.QueryRowContext(ctx, `SELECT tenant_id FROM vms WHERE id=?`, warmCold.Sandbox.VMID).Scan(&claimedTenantID); err != nil {
		t.Fatal(err)
	}
	if claimedTenantID != tenantB.TenantID {
		t.Fatalf("claimed warm VM tenant_id = %q, want %q", claimedTenantID, tenantB.TenantID)
	}

	// Subsequent MaintainWarmPool reuses the existing golden snapshot without rebuilding:
	// launches exactly 1 replacement warm VM for shapeA.
	launchesBeforeRefill := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launchesBeforeRefill; got != 1 {
		t.Fatalf("refill MaintainWarmPool launches = %d, want 1 (no golden rebuild)", got)
	}
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE tenant_id='' AND source_sandbox_id='' AND state='ready' AND published=1`).Scan(&goldenCount); err != nil {
		t.Fatal(err)
	}
	if goldenCount != 2 {
		t.Fatalf("public golden snapshots after refill = %d, want 2", goldenCount)
	}

	// ShapeC has no warm pool -> cold-start falls back to cold boot.
	coldMiss, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-warm-miss", types.Command{
		Image:      harness.DefaultImage,
		Shape:      shapeC,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if coldMiss.Sandbox.ProvisionSource != "cold" {
		t.Fatalf("unmatched shape cold claim ProvisionSource = %q, want cold", coldMiss.Sandbox.ProvisionSource)
	}

	// Root can delete a public golden snapshot; once deleted, cold-start must NOT
	// claim stale warm VMs backed by that deleted golden even before MaintainWarmPool runs.
	var shapeAGoldenID string
	if err := cp.DB.QueryRowContext(ctx, `SELECT id FROM snapshots WHERE pool_key=?`, snapshot.PoolKey(harness.DefaultImage, shapeA)).Scan(&shapeAGoldenID); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(shapeAGoldenID, "gold-") {
		t.Fatalf("pool golden ID = %q, want gold-* prefix", shapeAGoldenID)
	}
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "goldens", shapeAGoldenID, "manifest.json")); err != nil {
		t.Fatalf("expected golden manifest under <dataDir>/goldens/%s: %v", shapeAGoldenID, err)
	}
	rootWithTenant := auth.Principal{
		Root:     true,
		TenantID: cp.Tenant.TenantID,
	}
	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, rootWithTenant, "root-del-golden", shapeAGoldenID); err != nil {
		t.Fatalf("root DeleteCheckpoint(public golden) failed: %v", err)
	}
	afterDelClaim, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-after-golden-del", types.Command{
		Image:      harness.DefaultImage,
		Shape:      shapeA,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if afterDelClaim.Sandbox.ProvisionSource != "cold" {
		t.Fatalf("cold claim after golden deletion ProvisionSource = %q, want cold", afterDelClaim.Sandbox.ProvisionSource)
	}
}

func TestTenantSnapshotsPrivateAndIsolatedFromColdWarmPool(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()
	tenantB := createSecondaryTenant(t, cp, "tenant-b")

	// Tenant A builds a custom template snapshot -> belongs to tenant A only.
	tenantBuilt, err := cp.App.Sandbox.Build(ctx, cp.Tenant, "build-tenant-a", types.Command{
		Image:  harness.DefaultImage,
		Shape:  harness.DefaultShape,
		Warmup: "echo tenant-a-secret-setup",
	})
	if err != nil {
		t.Fatal(err)
	}

	if !strings.HasPrefix(tenantBuilt.ID, "snap-") {
		t.Fatalf("tenant Build ID = %q, want snap-* prefix", tenantBuilt.ID)
	}
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "snapshots", tenantBuilt.ID, "manifest.json")); err != nil {
		t.Fatalf("expected build snapshot under <dataDir>/snapshots/%s: %v", tenantBuilt.ID, err)
	}

	// Tenant A also takes a sandbox checkpoint -> belongs to tenant A only.
	sbA, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-src", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	privateCP, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "ckpt-private", types.Command{
		SandboxID: sbA.Sandbox.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(privateCP.ID, "ckpt-") {
		t.Fatalf("sandbox Checkpoint ID = %q, want ckpt-* prefix", privateCP.ID)
	}
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "snapshots", privateCP.ID, "manifest.json")); err != nil {
		t.Fatalf("expected checkpoint under <dataDir>/snapshots/%s: %v", privateCP.ID, err)
	}

	// Tenant B cannot see, claim, or delete tenant A's build snapshot or checkpoint.
	listB, err := cp.App.Catalog.Checkpoints(ctx, tenantB)
	if err != nil {
		t.Fatal(err)
	}
	if len(listB) != 0 {
		t.Fatalf("tenant B Checkpoints() = %+v, want empty", listB)
	}
	for _, snapID := range []string{tenantBuilt.ID, privateCP.ID} {
		if _, err := cp.App.Catalog.GetCheckpoint(ctx, tenantB, snapID); !errors.Is(err, auth.ErrNotVisible) {
			t.Fatalf("tenant B GetCheckpoint(%s) = %v, want auth.ErrNotVisible", snapID, err)
		}
		if _, err := cp.App.Sandbox.Claim(ctx, tenantB, "claim-"+snapID, types.Command{
			SnapshotID: snapID,
			TTLSeconds: 60,
			Policy: types.Policy{
				Mode: types.PolicyModeNone,
			},
		}); !errors.Is(err, auth.ErrNotVisible) {
			t.Fatalf("tenant B Claim(%s) = %v, want auth.ErrNotVisible", snapID, err)
		}
		if err := cp.App.Sandbox.DeleteCheckpoint(ctx, tenantB, "del-"+snapID, snapID); !errors.Is(err, auth.ErrNotVisible) {
			t.Fatalf("tenant B DeleteCheckpoint(%s) = %v, want auth.ErrNotVisible", snapID, err)
		}
	}

	// Even if tenant A's custom build snapshot is warmed explicitly by snapshot ID,
	// tenant B's cold-start Claim(image, shape) must NEVER consume tenant A's warm VM.
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:      harness.DefaultShape,
			SnapshotID: tenantBuilt.SnapshotID,
			Target:     1,
		},
	})
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	coldB, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-b-no-leak", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if coldB.Sandbox.ProvisionSource != "cold" {
		t.Fatalf("tenant B cold claim ProvisionSource = %q, want cold (must not consume tenant A build warm VM)", coldB.Sandbox.ProvisionSource)
	}
}

func TestCheckpointAndForkNeverUseWarmPool(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	golden, err := cp.App.Sandbox.Build(ctx, cp.Tenant, "build-for-fork", types.Command{
		Image: harness.DefaultImage,
		Shape: harness.DefaultShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	src, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-for-ckpt", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "ckpt-no-warm", types.Command{
		SandboxID: src.Sandbox.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Configure both template build and private checkpoint in WarmTargets:
	// MaintainWarmPool must only warm the template snapshot, never the private checkpoint.
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:      harness.DefaultShape,
			SnapshotID: golden.SnapshotID,
			Target:     1,
		},
		{
			Shape:      harness.DefaultShape,
			SnapshotID: ckpt.SnapshotID,
			Target:     1,
		},
	})
	launchesBefore := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launchesBefore; got != 1 {
		t.Fatalf("MaintainWarmPool launched %d VMs, want 1 (template only, not checkpoint)", got)
	}

	// Claiming from checkpoint uses golden clone, never warm pool.
	ckptClaim, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-ckpt", types.Command{
		SnapshotID: ckpt.SnapshotID,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ckptClaim.Sandbox.ProvisionSource != "golden" {
		t.Fatalf("checkpoint claim ProvisionSource = %q, want golden", ckptClaim.Sandbox.ProvisionSource)
	}

	// Forking from snapshot does NOT consume the ready warm VM.
	forked, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "fork-golden", types.Command{
		CheckpointID: golden.ID,
		Count:        1,
		TTLSeconds:   60,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(forked.Sandboxes) != 1 || forked.Sandboxes[0].ProvisionSource != "fork" {
		t.Fatalf("fork result = %+v, want 1 fork sandbox", forked)
	}
	var warmRemaining int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM vms WHERE purpose='warm' AND backing_snapshot_id=?`, golden.SnapshotID).Scan(&warmRemaining); err != nil {
		t.Fatal(err)
	}
	if warmRemaining != 1 {
		t.Fatalf("warm VMs remaining after fork = %d, want 1", warmRemaining)
	}
}

func TestWarmPoolAdoptAndGCWithEmptyTenantID(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	targets := []sandbox.WarmTarget{
		{
			Shape:  harness.DefaultShape,
			Image:  harness.DefaultImage,
			Target: 2,
		},
	}
	cp.ReopenWithWarmTargets(t, targets)
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}

	// Reopen runs Adopt(); live unclaimed warm VMs (tenant_id='') survive restart.
	cp.ReopenWithWarmTargets(t, targets)
	launchesBeforeClaim := cp.Backend.Count("launch")
	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-after-adopt", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || claimed.Sandbox.ProvisionSource != "warm" {
		t.Fatalf("claim after adopt = %+v, %v", claimed, err)
	}
	if cp.Backend.Count("launch") != launchesBeforeClaim {
		t.Fatal("adopted warm VM was not reused by cold claim")
	}

	// Mark the remaining unclaimed warm VM as deleting and verify GC collects it cleanly.
	var remainingWarmID string
	if err := cp.DB.QueryRowContext(ctx, `SELECT id FROM vms WHERE purpose='warm' AND tenant_id='' LIMIT 1`).Scan(&remainingWarmID); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.DB.ExecContext(ctx, `UPDATE vms SET state='deleting' WHERE id=?`, remainingWarmID); err != nil {
		t.Fatal(err)
	}
	run, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.Collected) != 1 || run.Collected[0].ID != remainingWarmID {
		t.Fatalf("GC collected = %+v, want warm VM %s", run.Collected, remainingWarmID)
	}
}

func TestSeparateStateDirAndDataDirLayout(t *testing.T) {
	t.Parallel()
	rootDir := t.TempDir()
	stateDir := filepath.Join(rootDir, "state")
	dataDir := filepath.Join(rootDir, "data")
	ctx := context.Background()

	app, err := application.Open(application.Options{
		StateDir:     stateDir,
		DataDir:      dataDir,
		Initialize:   true,
		Backend:      fake.NewBackend(),
		Guest:        &fake.Guest{},
		Egress:       fake.NewEgress(),
		AdminToken:   harness.RootToken,
		MaxMemoryMiB: 16384,
		MaxVCPUs:     16,
		WarmTargets: []sandbox.WarmTarget{
			{
				Shape:  harness.DefaultShape,
				Image:  harness.DefaultImage,
				Target: 1,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	oci.SeedReadyImage(t, app.State.Database(), dataDir, harness.DefaultImage)
	if _, err := app.Tenants.PutTenant(ctx, auth.Principal{
		Root: true,
	}, types.Tenant{
		ID:            "tenant",
		Token:         harness.TenantToken,
		MaxSandboxes:  8,
		MaxStorageMiB: 4096,
	}); err != nil {
		_ = app.Close(ctx)
		t.Fatal(err)
	}
	if err := app.Sandbox.MaintainWarmPool(ctx); err != nil {
		_ = app.Close(ctx)
		t.Fatal(err)
	}

	tenantPrincipal := auth.Principal{
		TenantID: "tenant",
	}
	claimed, err := app.Sandbox.Claim(ctx, tenantPrincipal, "sep-claim", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || claimed.Sandbox.ProvisionSource != "warm" {
		_ = app.Close(ctx)
		t.Fatalf("claim = %+v, %v", claimed, err)
	}
	ckpt, err := app.Sandbox.Checkpoint(ctx, tenantPrincipal, "sep-ckpt", types.Command{
		SandboxID: claimed.Sandbox.ID,
	})
	if err != nil {
		_ = app.Close(ctx)
		t.Fatal(err)
	}

	// Verify stateDir holds DB/lock/credentials, while dataDir holds images/vms/goldens/snapshots.
	if _, err := os.Stat(filepath.Join(stateDir, "silo.db")); err != nil {
		_ = app.Close(ctx)
		t.Fatalf("expected silo.db in stateDir: %v", err)
	}
	for _, unexpected := range []string{"goldens", "snapshots", "vms"} {
		if _, err := os.Stat(filepath.Join(stateDir, unexpected)); !os.IsNotExist(err) {
			_ = app.Close(ctx)
			t.Fatalf("stateDir unexpectedly contains %s", unexpected)
		}
	}
	if _, err := os.Stat(filepath.Join(dataDir, "snapshots", ckpt.ID, "manifest.json")); err != nil {
		_ = app.Close(ctx)
		t.Fatalf("expected checkpoint in dataDir/snapshots: %v", err)
	}
	goldEntries, err := os.ReadDir(filepath.Join(dataDir, "goldens"))
	if err != nil || len(goldEntries) != 1 || !strings.HasPrefix(goldEntries[0].Name(), "gold-") {
		_ = app.Close(ctx)
		t.Fatalf("dataDir/goldens = %v, %v, want 1 gold-* entry", goldEntries, err)
	}

	if err := app.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if verified, err := application.InspectStateReport(ctx, stateDir, dataDir); err != nil || verified != 2 {
		t.Fatalf("InspectStateReport(stateDir, dataDir) = (%d, %v), want (2, nil)", verified, err)
	}
}
