package component_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/host/erofs"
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

func TestImageImportReusesCacheForRepeatedDiffIDsWithinSingleImage(t *testing.T) {
	t.Parallel()
	oci.RequireEROFS(t)
	ctx := context.Background()

	cp := harness.OpenBareControlPlane(t, "")
	layout, baseLayers, _ := oci.LayeredLayout(t)
	emptyLayer := oci.PutLayer(t, layout, nil, true)
	payloadEntries := []oci.TarEntry{
		oci.DirEntry("dup"),
		oci.FileEntry("dup/file.txt", "same-uncompressed-payload"),
	}
	dupGzip := oci.PutLayer(t, layout, payloadEntries, true)
	dupRaw := oci.PutLayer(t, layout, payloadEntries, false)
	if dupGzip.Diff != dupRaw.Diff || dupGzip.Descriptor.Digest == dupRaw.Descriptor.Digest {
		t.Fatalf("expected same diff_id with distinct blob digests: gzip=%+v raw=%+v", dupGzip, dupRaw)
	}

	layers := append([]oci.Layer{}, baseLayers...)
	layers = append(layers, emptyLayer, dupGzip, emptyLayer, dupRaw)
	digest := oci.PutManifest(t, layout, "repeated-diff-ids", layers)

	manifest, err := cp.ImportOCI(ctx, erofs.ImageImportOptions{
		Layout:   layout,
		Digest:   digest,
		MaxBytes: 4 << 20,
		MaxFiles: 1000,
	})
	if err != nil {
		t.Fatalf("import OCI with repeated diff_ids: %v", err)
	}
	if len(manifest.DiffIDs) != len(layers) || len(manifest.Artifacts) != len(layers)+1 {
		t.Fatalf("manifest layers/artifacts = (%d, %d), want (%d, %d)", len(manifest.DiffIDs), len(manifest.Artifacts), len(layers), len(layers)+1)
	}
	firstEmpty := manifest.Artifacts[1+len(baseLayers)]
	secondEmpty := manifest.Artifacts[1+len(baseLayers)+2]
	if firstEmpty.Path != secondEmpty.Path || firstEmpty.SHA256 != secondEmpty.SHA256 || firstEmpty.DeviceID == secondEmpty.DeviceID {
		t.Fatalf("repeated empty layers mismatch: first=%+v second=%+v", firstEmpty, secondEmpty)
	}
	firstDup := manifest.Artifacts[1+len(baseLayers)+1]
	secondDup := manifest.Artifacts[1+len(baseLayers)+3]
	if firstDup.Path != secondDup.Path || firstDup.SHA256 != secondDup.SHA256 || firstDup.DeviceID == secondDup.DeviceID {
		t.Fatalf("repeated non-empty layers mismatch: first=%+v second=%+v", firstDup, secondDup)
	}
	imageDir, err := image.Directory(cp.StateDir, digest)
	if err != nil {
		t.Fatal(err)
	}
	bindings, err := manifest.ReadOnlyBindings(imageDir)
	if err != nil {
		t.Fatalf("ReadOnlyBindings after repeated diff_id import: %v", err)
	}
	if len(bindings) != len(layers)+1 {
		t.Fatalf("bindings len = %d, want %d", len(bindings), len(layers)+1)
	}

	// A distinct compressed blob lying about an earlier layer's diff_id must still be rejected.
	tampered := oci.PutLayer(t, layout, []oci.TarEntry{oci.FileEntry("dup/evil.txt", "different")}, true)
	tampered.Diff = dupGzip.Diff
	badLayers := append([]oci.Layer{}, baseLayers...)
	badLayers = append(badLayers, dupGzip, tampered)
	badDigest := oci.PutManifest(t, layout, "tampered-repeated-diff-id", badLayers)
	cpBad := harness.OpenBareControlPlane(t, "")
	if _, err := cpBad.ImportOCI(ctx, erofs.ImageImportOptions{
		Layout:   layout,
		Digest:   badDigest,
		MaxBytes: 4 << 20,
		MaxFiles: 1000,
	}); err == nil {
		t.Fatal("expected import to reject mismatched blob claiming earlier layer's diff_id")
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
