// Package oci constructs synthetic OCI image layouts, EROFS extraction trees,
// and pre-sealed image records for Haven's test suites.
package oci

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	ocidigest "github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/loom/erofs"
)

// TarEntry describes one entry written into a synthetic OCI layer tar stream.
type TarEntry struct {
	Header tar.Header
	data   string
}

// Layer pairs a committed OCI blob descriptor with its uncompressed diff digest.
type Layer struct {
	Descriptor v1.Descriptor
	Diff       ocidigest.Digest
}

// DirEntry constructs a directory tar entry with stable deterministic metadata.
func DirEntry(name string) TarEntry {
	return TarEntry{
		Header: tar.Header{
			Name:     name,
			Typeflag: tar.TypeDir,
			Mode:     0o750,
			Uid:      123,
			Gid:      456,
			ModTime:  time.Unix(1700000000, 0),
		},
	}
}

// FileEntry constructs a regular file tar entry with stable deterministic metadata.
func FileEntry(name, data string) TarEntry {
	return TarEntry{
		Header: tar.Header{
			Name:     name,
			Typeflag: tar.TypeReg,
			Mode:     0o640,
			Uid:      123,
			Gid:      456,
			ModTime:  time.Unix(1700000000, 0),
		},
		data: data,
	}
}

// HardEntry constructs a hardlink tar entry pointing to target.
func HardEntry(name, target string) TarEntry {
	e := FileEntry(name, "")
	e.Header.Typeflag, e.Header.Linkname = tar.TypeLink, target
	return e
}

func tarEntries(t *testing.T, entries []TarEntry) []byte {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, entry := range entries {
		h := entry.Header
		h.Size = int64(len(entry.data))
		if err := w.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(entry.data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// PutBlob writes raw bytes into layout/blobs/sha256 and returns its OCI descriptor.
func PutBlob(t *testing.T, layout string, b []byte, media string) v1.Descriptor {
	t.Helper()
	d := ocidigest.FromBytes(b)
	p := filepath.Join(layout, "blobs", "sha256", d.Encoded())
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return v1.Descriptor{
		MediaType: media,
		Digest:    d,
		Size:      int64(len(b)),
	}
}

// PutLayer packs entries into a tar (optionally gzip-compressed) OCI layer blob.
func PutLayer(t *testing.T, layout string, entries []TarEntry, compressed bool) Layer {
	t.Helper()
	raw := tarEntries(t, entries)
	data, media := raw, v1.MediaTypeImageLayer
	if compressed {
		var b bytes.Buffer
		g := gzip.NewWriter(&b)
		if _, err := g.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
		data, media = b.Bytes(), v1.MediaTypeImageLayerGzip
	}
	return Layer{
		Descriptor: PutBlob(t, layout, data, media),
		Diff:       ocidigest.FromBytes(raw),
	}
}

// PutManifest writes an OCI config, manifest, oci-layout, and index.json for layers.
func PutManifest(t *testing.T, layout, variant string, layers []Layer) string {
	t.Helper()
	cfg := v1.Image{
		Platform: v1.Platform{
			Architecture: runtime.GOARCH,
			OS:           "linux",
		},
		Config: v1.ImageConfig{
			Labels: map[string]string{
				"variant": variant,
			},
		},
		RootFS: v1.RootFS{
			Type: "layers",
		},
	}
	manifest := v1.Manifest{
		Versioned: specs.Versioned{
			SchemaVersion: 2,
		},
		MediaType: v1.MediaTypeImageManifest,
	}
	for _, layer := range layers {
		cfg.RootFS.DiffIDs = append(cfg.RootFS.DiffIDs, layer.Diff)
		manifest.Layers = append(manifest.Layers, layer.Descriptor)
	}
	b, _ := json.Marshal(cfg)
	manifest.Config = PutBlob(t, layout, b, v1.MediaTypeImageConfig)
	b, _ = json.Marshal(manifest)
	desc := PutBlob(t, layout, b, v1.MediaTypeImageManifest)
	if err := fsutil.WriteJSON(filepath.Join(layout, "oci-layout"), v1.ImageLayout{
		Version: "1.0.0",
	}); err != nil {
		t.Fatal(err)
	}
	if err := fsutil.WriteJSON(
		filepath.Join(layout, "index.json"),
		v1.Index{
			Versioned: specs.Versioned{
				SchemaVersion: 2,
			},
			Manifests: []v1.Descriptor{desc},
		},
	); err != nil {
		t.Fatal(err)
	}
	return desc.Digest.String()
}

// BootLayerEntries returns the minimal boot, systemd, and sandbox-agent files
// required by Haven's image importer.
func BootLayerEntries() []TarEntry {
	return []TarEntry{
		DirEntry("boot"),
		FileEntry("boot/vmlinux", "kernel-test"),
		FileEntry("boot/initramfs", "initramfs-test"),
		DirEntry("usr"),
		DirEntry("usr/lib"),
		DirEntry("usr/lib/systemd"),
		FileEntry("usr/lib/systemd/systemd", "systemd-test"),
		DirEntry("usr/local"),
		DirEntry("usr/local/libexec"),
		FileEntry("usr/local/libexec/sandbox-agent", "agent-test"),
		DirEntry("etc"),
		DirEntry("etc/systemd"),
		DirEntry("etc/systemd/system"),
		DirEntry("etc/systemd/system/sysinit.target.wants"),
		FileEntry("etc/systemd/system/sysinit.target.wants/sandbox-agent.service", "service-test"),
	}
}

// LayeredLayout builds a two-layer OCI directory exercising overrides, whiteouts,
// opaque directories, hardlinks, PAX xattrs, and sub-second timestamps.
func LayeredLayout(t *testing.T) (string, []Layer, string) {
	t.Helper()
	layout := t.TempDir()
	base := append(
		BootLayerEntries(),
		FileEntry("override", "base"),
		FileEntry("removed", "remove me"),
		DirEntry("opaque"),
		FileEntry("opaque/old", "hide me"),
		FileEntry("shared.bin", strings.Repeat("shared-content", 8192)),
		HardEntry("hard.bin", "shared.bin"),
	)
	base[len(base)-2].Header.PAXRecords = map[string]string{
		"SCHILY.xattr.user.fixture": "retained",
	}
	base[len(base)-2].Header.Format = tar.FormatPAX
	base[len(base)-2].Header.ModTime = time.Unix(1700000000, 123456789)
	top := []TarEntry{
		FileEntry("override", "top"),
		FileEntry(".wh.removed", ""),
		DirEntry("opaque"),
		FileEntry("opaque/.wh..wh..opq", ""),
		FileEntry("opaque/new", "new child"),
	}
	layers := []Layer{
		PutLayer(t, layout, base, true),
		PutLayer(t, layout, top, false),
	}
	digest := PutManifest(t, layout, "first", layers)
	return layout, layers, digest
}

// MinimalImport builds a single-layer OCI layout ready for synchronous Import
// tests, skipping (or failing if SANDBOX_REQUIRE_EROFS_TESTS=1) when EROFS
// tools are absent.
func MinimalImport(t *testing.T) erofs.ImageImportOptions {
	t.Helper()
	ctx := context.Background()
	_, err := erofs.ImageTools(ctx)
	if err == nil {
		err = erofs.RunImageTool(ctx, t.TempDir(), "mkfs.erofs", "--version")
	}
	if err != nil {
		if os.Getenv("SANDBOX_REQUIRE_EROFS_TESTS") == "1" {
			t.Fatal(err)
		}
		t.Skipf("actual EROFS tool/namespace unavailable: %v", err)
	}
	layout := t.TempDir()
	layer := PutLayer(t, layout, BootLayerEntries(), false)
	digest := PutManifest(t, layout, "minimal", []Layer{layer})
	return erofs.ImageImportOptions{
		Layout:   layout,
		Digest:   digest,
		MaxBytes: 1 << 20,
		MaxFiles: 128,
	}
}
