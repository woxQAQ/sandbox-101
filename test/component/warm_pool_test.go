package component_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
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
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE kind='golden' AND state='ready' AND published=0`).Scan(&goldenCount); err != nil {
		t.Fatal(err)
	}
	if goldenCount != 2 {
		t.Fatalf("pool golden snapshots = %d, want 2", goldenCount)
	}

	// Background GC never reclaims a ready, unpublished golden.
	if _, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{Batch: 64}); err != nil {
		t.Fatal(err)
	}
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE kind='golden' AND state='ready'`).Scan(&goldenCount); err != nil {
		t.Fatal(err)
	}
	if goldenCount != 2 {
		t.Fatalf("GC reclaimed ready goldens: remaining = %d, want 2", goldenCount)
	}

	// Pool goldens are invisible to every tenant: neither resource listing exposes
	// them, and direct reads or deletes by gold-* ID report not found.
	var shapeAGoldenID string
	if err := cp.DB.QueryRowContext(ctx, `SELECT id FROM snapshots WHERE pool_key=?`, snapshot.PoolKey(harness.DefaultImage, shapeA)).Scan(&shapeAGoldenID); err != nil {
		t.Fatal(err)
	}
	templatesB, err := cp.App.Catalog.Templates(ctx, tenantB)
	if err != nil {
		t.Fatal(err)
	}
	checkpointsB, err := cp.App.Catalog.Checkpoints(ctx, tenantB)
	if err != nil {
		t.Fatal(err)
	}
	if len(templatesB) != 0 || len(checkpointsB) != 0 {
		t.Fatalf("tenant B sees golden-backed resources: templates=%+v checkpoints=%+v", templatesB, checkpointsB)
	}
	if _, err := cp.App.Catalog.GetTemplate(ctx, tenantB, shapeAGoldenID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B GetTemplate(golden) = %v, want ErrNotFound", err)
	}
	if _, err := cp.App.Catalog.GetCheckpoint(ctx, tenantB, shapeAGoldenID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B GetCheckpoint(golden) = %v, want ErrNotFound", err)
	}
	if err := cp.App.Sandbox.DeleteTemplate(ctx, tenantB, "del-golden-b", shapeAGoldenID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B DeleteTemplate(golden) = %v, want ErrNotFound", err)
	}

	// Tenant B cold-starts (Image + ShapeA) -> hits shapeA warm VM without launching.
	launchesBeforeClaim := cp.Backend.Count("launch")
	warmCold, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-warm-hit", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(shapeA),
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
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE kind='golden' AND state='ready' AND published=0`).Scan(&goldenCount); err != nil {
		t.Fatal(err)
	}
	if goldenCount != 2 {
		t.Fatalf("pool golden snapshots after refill = %d, want 2", goldenCount)
	}

	// ShapeC has no warm pool -> cold-start falls back to cold boot.
	coldMiss, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-warm-miss", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(shapeC),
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

	// Exhaust the two shapeA warm VMs and verify the next claim clones the durable
	// golden (tier 2) instead of cold booting.
	for i := 0; i < 2; i++ {
		drained, err := cp.App.Sandbox.Claim(ctx, tenantB, "warm-drain-"+strconv.Itoa(i), types.ClaimSandboxRequest{
			Image:      harness.DefaultImage,
			Shape:      harness.ShapePtr(shapeA),
			TTLSeconds: 60,
			Policy: types.Policy{
				Mode: types.PolicyModeNone,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if drained.Sandbox.ProvisionSource != types.ProvisionWarm {
			t.Fatalf("warm drain %d ProvisionSource = %q, want warm", i, drained.Sandbox.ProvisionSource)
		}
	}
	cloneLaunches := 0
	cp.Backend.Before = func(op string, res hosttypes.Resource) error {
		if op == "launch" && res.RestoreDir != "" {
			cloneLaunches++
		}
		return nil
	}
	cloned, err := cp.App.Sandbox.Claim(ctx, tenantB, "clone-from-golden", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(shapeA),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if cloned.Sandbox.ProvisionSource != types.ProvisionClone {
		t.Fatalf("exhausted pool ProvisionSource = %q, want clone", cloned.Sandbox.ProvisionSource)
	}
	if cloneLaunches != 1 {
		t.Fatalf("golden clone launched %d VM restore boots, want 1", cloneLaunches)
	}
	cloneLaunchesAtClaim := cloneLaunches

	// A golden is a cache of the warm-pool configuration, not an operator-managed
	// resource: dropping the (image, shape) target retires it.
	if !strings.HasPrefix(shapeAGoldenID, "gold-") {
		t.Fatalf("pool golden ID = %q, want gold-* prefix", shapeAGoldenID)
	}
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "goldens", shapeAGoldenID, "manifest.json")); err != nil {
		t.Fatalf("expected golden manifest under <dataDir>/goldens/%s: %v", shapeAGoldenID, err)
	}
	cp.ReopenWithWarmTargets(t, nil)
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if cloneLaunches != cloneLaunchesAtClaim {
		t.Fatalf("target removal launched %d extra VMs, want none", cloneLaunches-cloneLaunchesAtClaim)
	}
	// Nothing pins the retired golden any more, so retirement reclaims it at once;
	// an in-flight clone would defer the same work to the next GC pass.
	var remaining int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE kind='golden'`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("goldens left after target removal = %d, want 0", remaining)
	}
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "goldens", shapeAGoldenID)); !os.IsNotExist(err) {
		t.Fatalf("retired golden files still present: %v", err)
	}
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM vms WHERE purpose='warm'`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("warm VMs left after target removal = %d, want 0", remaining)
	}
	if _, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{Batch: 64}); err != nil {
		t.Fatal(err)
	}

	// Without the golden the same claim degrades to a cold boot.
	coldAfterRetire, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-after-golden-retire", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(shapeA),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if coldAfterRetire.Sandbox.ProvisionSource != types.ProvisionCold {
		t.Fatalf("cold claim after golden retirement ProvisionSource = %q, want cold", coldAfterRetire.Sandbox.ProvisionSource)
	}
}

func TestTenantSnapshotsPrivateAndIsolatedFromColdWarmPool(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()
	tenantB := createSecondaryTenant(t, cp, "tenant-b")

	// Tenant A builds a custom template snapshot -> belongs to tenant A only.
	tenantBuilt, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "build-tenant-a", types.CreateTemplateRequest{
		Image:  harness.DefaultImage,
		Shape:  harness.DefaultShape,
		Warmup: "echo tenant-a-secret-setup",
	})
	if err != nil {
		t.Fatal(err)
	}

	if !strings.HasPrefix(tenantBuilt.ID, "tpl-") {
		t.Fatalf("tenant template ID = %q, want tpl-* prefix", tenantBuilt.ID)
	}
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "snapshots", tenantBuilt.ID, "manifest.json")); err != nil {
		t.Fatalf("expected template under <dataDir>/snapshots/%s: %v", tenantBuilt.ID, err)
	}

	// Tenant A also takes a sandbox checkpoint -> belongs to tenant A only.
	sbA, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-src", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	privateCP, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "ckpt-private", sbA.Sandbox.ID, types.CreateCheckpointRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(privateCP.ID, "ckpt-") {
		t.Fatalf("sandbox Checkpoint ID = %q, want ckpt-* prefix", privateCP.ID)
	}
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "snapshots", privateCP.ID, "manifest.json")); err != nil {
		t.Fatalf("expected checkpoint under <dataDir>/snapshots/%s: %v", privateCP.ID, err)
	}

	// Tenant B cannot see, claim, or delete tenant A's template or checkpoint.
	templatesB, err := cp.App.Catalog.Templates(ctx, tenantB)
	if err != nil {
		t.Fatal(err)
	}
	checkpointsB, err := cp.App.Catalog.Checkpoints(ctx, tenantB)
	if err != nil {
		t.Fatal(err)
	}
	if len(templatesB) != 0 || len(checkpointsB) != 0 {
		t.Fatalf("tenant B sees tenant A state: templates=%+v checkpoints=%+v", templatesB, checkpointsB)
	}
	if _, err := cp.App.Catalog.GetTemplate(ctx, tenantB, tenantBuilt.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B GetTemplate = %v, want ErrNotFound", err)
	}
	if _, err := cp.App.Catalog.GetCheckpoint(ctx, tenantB, privateCP.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B GetCheckpoint = %v, want ErrNotFound", err)
	}
	for _, source := range []struct {
		name string
		req  types.ClaimSandboxRequest
	}{
		{"template", types.ClaimSandboxRequest{TemplateID: tenantBuilt.ID, TTLSeconds: 60, Policy: types.Policy{Mode: types.PolicyModeNone}}},
		{"checkpoint", types.ClaimSandboxRequest{CheckpointID: privateCP.ID, TTLSeconds: 60, Policy: types.Policy{Mode: types.PolicyModeNone}}},
	} {
		if _, err := cp.App.Sandbox.Claim(ctx, tenantB, "claim-"+source.name, source.req); !errors.Is(err, sandbox.ErrNotFound) {
			t.Fatalf("tenant B Claim(%s) = %v, want ErrNotFound", source.name, err)
		}
	}
	if err := cp.App.Sandbox.DeleteTemplate(ctx, tenantB, "del-template-b", tenantBuilt.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B DeleteTemplate = %v, want ErrNotFound", err)
	}
	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, tenantB, "del-ckpt-b", privateCP.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B DeleteCheckpoint = %v, want ErrNotFound", err)
	}

	// Even if tenant A's template is warmed explicitly by template ID, tenant B's
	// cold-start Claim(image, shape) must NEVER consume tenant A's warm VM.
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:      harness.DefaultShape,
			TemplateID: tenantBuilt.ID,
			Target:     1,
		},
	})
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	coldB, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-b-no-leak", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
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

	golden, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "build-for-fork", types.CreateTemplateRequest{
		Image: harness.DefaultImage,
		Shape: harness.DefaultShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	src, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-for-ckpt", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "ckpt-no-warm", src.Sandbox.ID, types.CreateCheckpointRequest{})
	if err != nil {
		t.Fatal(err)
	}

	// A checkpoint is never a valid warm target: only images and templates are.
	warmTargets := []sandbox.WarmTarget{
		{Shape: harness.DefaultShape, TemplateID: golden.ID, Target: 1},
		{Shape: harness.DefaultShape, TemplateID: ckpt.ID, Target: 1},
	}
	if err := sandbox.ValidateWarmTargets(warmTargets, 4); err == nil {
		t.Fatal("expected checkpoint to be rejected as a warm target")
	}
	cp.ReopenWithWarmTargets(t, warmTargets[:1])
	launchesBefore := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launchesBefore; got != 1 {
		t.Fatalf("MaintainWarmPool launched %d VMs, want 1 (template only, not checkpoint)", got)
	}

	// Claiming from checkpoint always clones, never drawing from the warm pool.
	ckptClaim, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-ckpt", types.ClaimSandboxRequest{
		CheckpointID: ckpt.ID,
		TTLSeconds:   60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ckptClaim.Sandbox.ProvisionSource != types.ProvisionClone {
		t.Fatalf("checkpoint claim ProvisionSource = %q, want clone", ckptClaim.Sandbox.ProvisionSource)
	}

	// Forking from snapshot does NOT consume the ready warm VM.
	forked, err := cp.App.Sandbox.ForkTemplate(ctx, cp.Tenant, "fork-template", golden.ID, types.ForkRequest{
		Count:      1,
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(forked.Sandboxes) != 1 || forked.Sandboxes[0].ProvisionSource != "fork" {
		t.Fatalf("fork result = %+v, want 1 fork sandbox", forked)
	}
	var warmRemaining int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM vms WHERE purpose='warm' AND backing_snapshot_id=?`, golden.ID).Scan(&warmRemaining); err != nil {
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
	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-after-adopt", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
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
	claimed, err := app.Sandbox.Claim(ctx, tenantPrincipal, "sep-claim", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || claimed.Sandbox.ProvisionSource != "warm" {
		_ = app.Close(ctx)
		t.Fatalf("claim = %+v, %v", claimed, err)
	}
	ckpt, err := app.Sandbox.Checkpoint(ctx, tenantPrincipal, "sep-ckpt", claimed.Sandbox.ID, types.CreateCheckpointRequest{})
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
