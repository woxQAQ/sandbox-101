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

func TestWarmPoolBuildsBootCacheAndRefills(t *testing.T) {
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

	// Each (image, shape) needs one cache build before the first refill.
	launchesBefore := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launchesBefore; got != 5 {
		t.Fatalf("first MaintainWarmPool launches = %d, want 5 (2 cache builds + 3 warm clones)", got)
	}

	assertStorage(t, cp, 0)
	assertCaches := func() {
		t.Helper()
		var count int
		err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM boot_caches b JOIN snapshots s ON s.id=b.snapshot_id
			WHERE s.state='ready' AND s.tenant_id=''`).Scan(&count)
		if err != nil || count != 2 {
			t.Fatalf("ready system caches = %d, %v, want 2", count, err)
		}
	}
	assertCaches()
	collectBatch(t, cp, 64, false)
	assertCaches()

	// Internal cache snapshots are invisible to tenants.
	var cacheID string
	if err := cp.DB.QueryRowContext(ctx, `SELECT s.id FROM boot_caches b JOIN snapshots s ON b.snapshot_id=s.id
		WHERE s.image_digest=? AND s.vcpus=? AND s.memory_mib=? AND s.disk_mib=?`,
		harness.DefaultImage, shapeA.VCPUs, shapeA.MemoryMiB, shapeA.DiskMiB).Scan(&cacheID); err != nil {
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
		t.Fatalf("tenant B sees cache-backed resources: templates=%+v checkpoints=%+v", templatesB, checkpointsB)
	}
	if _, err := cp.App.Catalog.GetTemplate(ctx, tenantB, cacheID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B GetTemplate(cache) = %v, want ErrNotFound", err)
	}
	if _, err := cp.App.Catalog.GetCheckpoint(ctx, tenantB, cacheID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B GetCheckpoint(cache) = %v, want ErrNotFound", err)
	}
	if err := cp.App.Sandbox.DeleteTemplate(ctx, tenantB, "del-cache-b", cacheID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B DeleteTemplate(cache) = %v, want ErrNotFound", err)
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

	// A refill reuses the existing cache and launches one replacement VM.
	launchesBeforeRefill := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launchesBeforeRefill; got != 1 {
		t.Fatalf("refill MaintainWarmPool launches = %d, want 1 (no cache rebuild)", got)
	}
	assertCaches()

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

	// After both warm VMs are claimed, Image falls back to cloning the cache.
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
	cloned, err := cp.App.Sandbox.Claim(ctx, tenantB, "clone-from-cache", types.ClaimSandboxRequest{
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
		t.Fatalf("cache clone launched %d VM restore boots, want 1", cloneLaunches)
	}
	cloneLaunchesAtClaim := cloneLaunches

	// Dropping the target retires its cache.
	if !strings.HasPrefix(cacheID, "snap-") {
		t.Fatalf("boot cache snapshot ID = %q, want snap-* prefix", cacheID)
	}
	cacheDir := filepath.Join(cp.App.State.DataDir(), "snapshots", cacheID)
	if _, err := os.Stat(filepath.Join(cacheDir, "manifest.json")); err != nil {
		t.Fatalf("expected boot cache manifest: %v", err)
	}
	cp.ReopenWithWarmTargets(t, nil)
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if cloneLaunches != cloneLaunchesAtClaim {
		t.Fatalf("target removal launched %d extra VMs, want none", cloneLaunches-cloneLaunchesAtClaim)
	}
	// The completed clones no longer pin the retired cache.
	var remaining int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE tenant_id=''`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("system snapshots left after target removal = %d, want 0", remaining)
	}
	if _, err := os.Stat(cacheDir); !os.IsNotExist(err) {
		t.Fatalf("retired cache files still present: %v", err)
	}
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM vms WHERE purpose='warm'`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("warm VMs left after target removal = %d, want 0", remaining)
	}
	if _, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 64,
	}); err != nil {
		t.Fatal(err)
	}

	// Without the cache the same claim degrades to a cold boot.
	coldAfterRetire, err := cp.App.Sandbox.Claim(ctx, tenantB, "cold-after-cache-retire", types.ClaimSandboxRequest{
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
		t.Fatalf("cold claim after cache retirement ProvisionSource = %q, want cold", coldAfterRetire.Sandbox.ProvisionSource)
	}
}

type upgradedBackend struct {
	*fake.Backend
}

func (b upgradedBackend) Compatibility() string {
	return b.Backend.Compatibility() + "-upgraded"
}

func TestBootCacheInvalidationAndRebuild(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"manifest", "compatibility"} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			cp := harness.OpenControlPlane(t, nil)
			ctx := t.Context()
			cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
				{
					Image:  harness.DefaultImage,
					Shape:  harness.DefaultShape,
					Target: 1,
				},
			})
			if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
				t.Fatal(err)
			}
			var oldID, vmID, digest string
			if err := cp.DB.QueryRowContext(ctx, `SELECT b.snapshot_id, v.id, s.manifest_sha256 FROM boot_caches b
				JOIN snapshots s ON s.id=b.snapshot_id JOIN vms v ON v.backing_snapshot_id=s.id WHERE v.purpose='warm'`).Scan(&oldID, &vmID, &digest); err != nil {
				t.Fatal(err)
			}
			if reason == "manifest" {
				// Validate once before changing only the sealed file.
				if _, err := cp.App.State.Snapshots().ReadManifestFromDisk(oldID, digest); err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(cp.StateDir, "snapshots", oldID, "manifest.json")
				if err := os.Chmod(path, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			} else {
				cp.Reopen(t, func(opts *application.Options) {
					opts.Backend = upgradedBackend{cp.Backend}
				})
			}
			claimCold := func() {
				t.Helper()
				sb := claimNoneSandbox(t, cp, cp.Tenant, "")
				if sb.ProvisionSource != types.ProvisionCold || sb.VMID == vmID {
					t.Fatalf("claim used stale cache or warm VM: %+v", sb)
				}
			}
			claimCold()
			cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
				if op == "capture" {
					return errors.New("cache rebuild failed")
				}
				return nil
			}
			if err := cp.App.Sandbox.MaintainWarmPool(ctx); err == nil {
				t.Fatal("expected cache rebuild failure")
			}
			cp.Backend.Before = nil
			var remaining int
			if err := cp.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM boot_caches) + (SELECT count(*) FROM vms WHERE id=?)`, vmID).Scan(&remaining); err != nil || remaining != 0 {
				t.Fatalf("stale cache and VM count = %d, %v", remaining, err)
			}
			claimCold()
			if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
				t.Fatal(err)
			}
			warm := claimNoneSandbox(t, cp, cp.Tenant, "")
			var backing string
			err := cp.DB.QueryRowContext(ctx, `SELECT b.snapshot_id FROM boot_caches b JOIN vms v ON v.backing_snapshot_id=b.snapshot_id WHERE v.id=?`, warm.VMID).Scan(&backing)
			if err != nil || backing == oldID || warm.VMID == vmID || warm.ProvisionSource != types.ProvisionWarm {
				t.Fatalf("claim after rebuild = %+v, backing=%s, %v", warm, backing, err)
			}
			assertStorage(t, cp, 3*harness.DefaultShape.DiskMiB)
		})
	}
}

type cacheProbeBackend struct {
	*fake.Backend

	onProbe func()
}

func (b *cacheProbeBackend) Compatibility() string {
	if probe := b.onProbe; probe != nil {
		b.onProbe = nil
		probe()
		return "incompatible"
	}
	return b.Backend.Compatibility()
}

func TestStaleBootCacheProbeCannotRetireReplacement(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	backend := &cacheProbeBackend{
		Backend: cp.Backend,
	}
	cp.Reopen(t, func(opts *application.Options) {
		opts.Backend = backend
		opts.WarmTargets = []sandbox.WarmTarget{
			{
				Image:  harness.DefaultImage,
				Shape:  harness.DefaultShape,
				Target: 1,
			},
		}
	})
	maintain := func() string {
		t.Helper()
		if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
			t.Fatal(err)
		}
		var id string
		if err := cp.DB.QueryRowContext(ctx, `SELECT snapshot_id FROM boot_caches`).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	old := maintain()
	// Prepare two valid captures for the same key. The probe observes the old
	// mapping and a competing writer installs the replacement during validation.
	if _, err := cp.DB.ExecContext(ctx, `DELETE FROM boot_caches`); err != nil {
		t.Fatal(err)
	}
	replacement := maintain()
	if _, err := cp.DB.ExecContext(ctx, `UPDATE boot_caches SET snapshot_id=?`, old); err != nil {
		t.Fatal(err)
	}
	var swapErr error
	backend.onProbe = func() {
		_, swapErr = cp.DB.ExecContext(ctx, `UPDATE boot_caches SET snapshot_id=? WHERE snapshot_id=?`, replacement, old)
	}
	captures := cp.Backend.Count("capture")
	if got := maintain(); got != replacement || swapErr != nil || backend.onProbe != nil || cp.Backend.Count("capture") != captures {
		t.Fatalf("stale probe changed replacement %s to %s, swap error=%v", replacement, got, swapErr)
	}
	collectBatch(t, cp, 64, false, types.GCItem{
		Kind: "snapshot",
		ID:   old,
	})
	if sb := claimNoneSandbox(t, cp, cp.Tenant, ""); sb.ProvisionSource != types.ProvisionWarm {
		t.Fatalf("replacement cache lost its warm capacity: %+v", sb)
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
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "snapshots", snapshotOf(t, cp.DB, tenantBuilt.ID), "manifest.json")); err != nil {
		t.Fatalf("expected manifest for template %s: %v", tenantBuilt.ID, err)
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
	if _, err := os.Stat(filepath.Join(cp.App.State.DataDir(), "snapshots", snapshotOf(t, cp.DB, privateCP.ID), "manifest.json")); err != nil {
		t.Fatalf("expected manifest for checkpoint %s: %v", privateCP.ID, err)
	}

	// A global catalog and the owning tenant must project the same joined metadata.
	for _, viewer := range []auth.Principal{cp.Root, cp.Tenant} {
		templates, err := cp.App.Catalog.Templates(ctx, viewer)
		if err != nil || len(templates) != 1 || templates[0] != tenantBuilt {
			t.Fatalf("templates for %s = %+v, %v", viewer.TenantID, templates, err)
		}
		checkpoints, err := cp.App.Catalog.Checkpoints(ctx, viewer)
		if err != nil || len(checkpoints) != 1 || checkpoints[0] != privateCP {
			t.Fatalf("checkpoints for %s = %+v, %v", viewer.TenantID, checkpoints, err)
		}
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
	if _, err := cp.App.Sandbox.Claim(ctx, tenantB, "claim-template", types.ClaimSandboxRequest{
		TemplateID: tenantBuilt.ID,
	}); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B Claim = %v, want ErrNotFound", err)
	}
	if _, err := cp.App.Sandbox.ClaimCheckpoint(ctx, tenantB, "claim-checkpoint", privateCP.ID, types.ClaimCheckpointRequest{}); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("tenant B ClaimCheckpoint = %v, want ErrNotFound", err)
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

func TestWarmPoolRetiresOnlyDamagedTemplateVMs(t *testing.T) {
	t.Parallel()
	for _, damage := range []string{"missing", "digest-mismatch", "access-denied"} {
		t.Run(damage, func(t *testing.T) {
			t.Parallel()
			if damage == "access-denied" && os.Geteuid() == 0 {
				t.Skip("root can read mode 000 files")
			}
			ctx := t.Context()
			cp := harness.OpenControlPlane(t, nil)
			tpl, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "", types.CreateTemplateRequest{
				Image: harness.DefaultImage,
				Shape: harness.DefaultShape,
			})
			if err != nil {
				t.Fatal(err)
			}
			cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
				{
					TemplateID: tpl.ID,
					Shape:      tpl.Shape,
					Target:     1,
				},
			})
			if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
				t.Fatal(err)
			}
			snap := snapshotOf(t, cp.DB, tpl.ID)
			var vm string
			if err := cp.DB.QueryRowContext(ctx, `SELECT id FROM vms WHERE purpose='warm' AND backing_snapshot_id=?`, snap).Scan(&vm); err != nil {
				t.Fatal(err)
			}
			dir := cp.App.State.Snapshots().Dir(snap)
			path := filepath.Join(dir, "manifest.json")
			switch damage {
			case "missing":
				if err := os.Chmod(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				err = os.Remove(path)
			case "digest-mismatch":
				if err := os.Chmod(path, 0o600); err != nil {
					t.Fatal(err)
				}
				err = os.WriteFile(path, []byte("{}"), 0o600)
			case "access-denied":
				err = os.Chmod(path, 0)
			}
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if got, err := cp.App.Catalog.GetTemplate(ctx, cp.Tenant, tpl.ID); err != nil || got.ID != tpl.ID || snapshotOf(t, cp.DB, tpl.ID) != snap {
				t.Fatalf("template or snapshot reference changed: %+v, %v", got, err)
			}
			if damage == "access-denied" {
				if err := os.Chmod(path, 0o400); err != nil {
					t.Fatal(err)
				}
				got, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
					TemplateID: tpl.ID,
				})
				if err != nil || got.Sandbox.VMID != vm || got.Sandbox.ProvisionSource != types.ProvisionWarm {
					t.Fatalf("original warm VM unavailable after restoring access: %+v, %v", got.Sandbox, err)
				}
				return
			}
			if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
				TemplateID: tpl.ID,
			}); !errors.Is(err, sandbox.ErrIncompatible) {
				t.Fatalf("claim from damaged template: %v", err)
			}
			var remaining int
			if err := cp.DB.QueryRowContext(ctx, `SELECT count(*) FROM vms WHERE id=? OR backing_snapshot_id=?`, vm, snap).Scan(&remaining); err != nil || remaining != 0 {
				t.Fatalf("VMs retained or rebuilt for damaged template: %d, %v", remaining, err)
			}
		})
	}
}

func twoWarmTemplates(t *testing.T, cp *harness.ControlPlane) []sandbox.WarmTarget {
	t.Helper()
	ctx := t.Context()
	var targets []sandbox.WarmTarget
	for _, warmup := range []string{"echo first > /workspace/marker", "echo second > /workspace/marker"} {
		tpl, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "", types.CreateTemplateRequest{
			Image:  harness.DefaultImage,
			Shape:  harness.DefaultShape,
			Warmup: warmup,
		})
		if err != nil {
			t.Fatal(err)
		}
		targets = append(targets, sandbox.WarmTarget{
			TemplateID: tpl.ID,
			Shape:      tpl.Shape,
			Target:     1,
		})
	}
	return targets
}

func TestWarmPoolReleasesTemplatePinsAfterMaintenance(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	targets := twoWarmTemplates(t, cp)
	cp.ReopenWithWarmTargets(t, targets)
	checkReleased := func() {
		t.Helper()
		for _, target := range targets {
			id := snapshotOf(t, cp.DB, target.TemplateID)
			if cp.App.State.Snapshots().Pinned(id) {
				t.Errorf("maintenance retained pin on %s", id)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "launch" {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted refill returned %v", err)
	}
	checkReleased()
	cp.Backend.Before = nil
	before := cp.Backend.Count("launch")
	// The retry fills both targets. A full pool needs no more launches.
	for range 2 {
		if err := cp.App.Sandbox.MaintainWarmPool(t.Context()); err != nil {
			t.Fatal(err)
		}
		checkReleased()
		if launches := cp.Backend.Count("launch") - before; launches != len(targets) {
			t.Fatalf("got %d launches since retry, want %d", launches, len(targets))
		}
	}
}

func TestWarmPoolSeparatesTemplatesWithSameImageAndShape(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	targets := twoWarmTemplates(t, cp)
	cp.ReopenWithWarmTargets(t, targets)
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	// Claim in reverse order so a pool keyed only by image and shape cannot rely on build order.
	for i := len(targets) - 1; i >= 0; i-- {
		id := targets[i].TemplateID
		want := snapshotOf(t, cp.DB, id)
		delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
			TemplateID: id,
		})
		if err != nil {
			t.Fatal(err)
		}
		var backing string
		if err := cp.DB.QueryRowContext(ctx, `SELECT backing_snapshot_id FROM vms WHERE id=?`, delivery.Sandbox.VMID).Scan(&backing); err != nil {
			t.Fatal(err)
		}
		if delivery.Sandbox.ProvisionSource != types.ProvisionWarm || backing != want {
			t.Fatalf("template %s claimed %s with backing %s, want warm with %s", id, delivery.Sandbox.ProvisionSource, backing, want)
		}
	}
}

func TestCheckpointAndForkNeverUseWarmPool(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "build-for-fork", types.CreateTemplateRequest{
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
		{
			Shape:      harness.DefaultShape,
			TemplateID: built.ID,
			Target:     1,
		},
		{
			Shape:      harness.DefaultShape,
			TemplateID: ckpt.ID,
			Target:     1,
		},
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
	ckptClaim, err := cp.App.Sandbox.ClaimCheckpoint(ctx, cp.Tenant, "claim-ckpt", ckpt.ID, types.ClaimCheckpointRequest{
		TTLSeconds: 60,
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
	forked, err := cp.App.Sandbox.ForkTemplate(ctx, cp.Tenant, "fork-template", built.ID, types.ForkRequest{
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
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM vms WHERE purpose='warm' AND backing_snapshot_id=?`, snapshotOf(t, cp.DB, built.ID)).Scan(&warmRemaining); err != nil {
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

	// Verify stateDir holds DB/lock/credentials, while dataDir holds images/vms/snapshots.
	if _, err := os.Stat(filepath.Join(stateDir, "silo.db")); err != nil {
		_ = app.Close(ctx)
		t.Fatalf("expected silo.db in stateDir: %v", err)
	}
	for _, unexpected := range []string{"snapshots", "vms"} {
		if _, err := os.Stat(filepath.Join(stateDir, unexpected)); !os.IsNotExist(err) {
			_ = app.Close(ctx)
			t.Fatalf("stateDir unexpectedly contains %s", unexpected)
		}
	}
	if _, err := os.Stat(filepath.Join(dataDir, "snapshots", snapshotOf(t, app.State.Database(), ckpt.ID), "manifest.json")); err != nil {
		_ = app.Close(ctx)
		t.Fatalf("expected checkpoint in dataDir/snapshots: %v", err)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, "snapshots"))
	if err != nil || len(entries) != 2 || !strings.HasPrefix(entries[0].Name(), "snap-") || !strings.HasPrefix(entries[1].Name(), "snap-") {
		_ = app.Close(ctx)
		t.Fatalf("dataDir/snapshots = %v, %v, want checkpoint and cache", entries, err)
	}

	if err := app.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if verified, orphaned, err := application.InspectStateReport(ctx, stateDir, dataDir); err != nil || verified != 2 || orphaned != 0 {
		t.Fatalf("InspectStateReport = (%d, %d, %v), want (2, 0, nil)", verified, orphaned, err)
	}
}
