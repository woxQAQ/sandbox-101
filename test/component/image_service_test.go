package component_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/test/oci"
	"github.com/woxQAQ/silo/types"
)

func TestImageLifecycleGCProtectsActiveReferencesAndCollectsOrphanCaches(t *testing.T) {
	t.Parallel()
	oci.RequireEROFS(t)
	ctx := context.Background()

	cp := harness.OpenControlPlane(t, nil)
	layout, _, digest := oci.LayeredLayout(t)
	if _, err := cp.App.Images.Import(ctx, cp.Root, types.ImageImport{
		Layout:   layout,
		Digest:   digest,
		MaxBytes: 4 << 20,
		MaxFiles: 1000,
	}); err != nil {
		t.Fatalf("import OCI layout: %v", err)
	}

	imageDir, err := image.Directory(cp.StateDir, digest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(imageDir, "image.json")); err != nil {
		t.Fatalf("imported image manifest missing: %v", err)
	}

	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "img-claim", types.Command{
		Action:     types.ActionClaim,
		Image:      digest,
		Shape:      harness.DefaultShape,
		TTLSeconds: 120,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatalf("claim imported image: %v", err)
	}

	interruptedWork := filepath.Join(cp.StateDir, "imports", "op-interrupted-test")
	if err := os.MkdirAll(interruptedWork, 0o700); err != nil {
		t.Fatal(err)
	}
	interruptedDigest := "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE images SET state='deleting', manifest=NULL WHERE digest=?`, digest); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO images(digest, layout, state, work_dir, host_bytes, created_at) VALUES(?, 'layered-erofs-v1', 'importing', ?, 0, '2026-01-01T00:00:00Z')`, interruptedDigest, interruptedWork)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := cp.App.Images.ReconcileStartup(ctx); err != nil {
		t.Fatal(err)
	}

	report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !containsGCItem(report.Deferred, "image", digest) {
		t.Fatalf("active image %s was not deferred: %+v", digest, report)
	}
	if !containsGCItem(report.Collected, "image", interruptedDigest) {
		t.Fatalf("interrupted image %s was not collected: %+v", interruptedDigest, report)
	}
	for _, item := range report.Collected {
		if item.Kind == "image_cache" {
			t.Fatalf("GC collected layer-cache %+v while its owning deleting image was still referenced", item)
		}
	}
	if _, err := os.Stat(interruptedWork); !os.IsNotExist(err) {
		t.Fatalf("interrupted import work_dir still exists: %v", err)
	}
	if _, err := os.Stat(imageDir); err != nil {
		t.Fatalf("active image directory was removed while still referenced: %v", err)
	}

	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "img-release", types.Command{
		Action:    types.ActionRelease,
		SandboxID: claimed.Sandbox.ID,
	}); err != nil {
		t.Fatal(err)
	}
	report, err = cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !containsGCItem(report.Collected, "image", digest) {
		t.Fatalf("unreferenced image %s was not collected: %+v", digest, report)
	}
	collectedCaches := 0
	for _, item := range report.Collected {
		if item.Kind == "image_cache" {
			collectedCaches++
		}
	}
	if collectedCaches == 0 {
		t.Fatalf("expected unreferenced layer-cache entries to be collected: %+v", report)
	}
	if _, err := os.Stat(imageDir); !os.IsNotExist(err) {
		t.Fatalf("collected image directory still exists: %v", err)
	}
}

func containsGCItem(items []types.GCItem, kind, id string) bool {
	for _, item := range items {
		if item.Kind == kind && item.ID == id {
			return true
		}
	}
	return false
}
