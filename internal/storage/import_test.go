package storage

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/erofs/go-erofs"
)

func TestMain(m *testing.M) {
	if handled, code := MaybeRunUnpackWorker(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	os.Exit(m.Run())
}

func TestImportImage(t *testing.T) {
	fixture := newOCIImage(t, nil)
	for _, req := range []ImportImageRequest{fixture.layout, fixture.archive(t, nil)} {
		t.Run(string(req.Kind), func(t *testing.T) {
			manager, err := NewHostManager(Config{
				DataDir: importTempDir(t),
			})
			checkImport(t, err)
			image, err := manager.ImportImage(t.Context(), req)
			checkImport(t, err)
			t.Cleanup(func() {
				checkImport(t, manager.RemoveImage(context.Background(), image.Digest, fixture.diffIDs))
			})
			// Reimport must preserve the devices referenced by an already published root.
			before, err := os.Stat(filepath.Join(manager.layout.DataDir, image.Meta.Layers[0].Path))
			checkImport(t, err)
			again, err := manager.ImportImage(t.Context(), req)
			checkImport(t, err)
			after, err := os.Stat(filepath.Join(manager.layout.DataDir, again.Meta.Layers[0].Path))
			checkImport(t, err)
			if !os.SameFile(before, after) {
				t.Fatal("reimport replaced a shared layer")
			}
			if image.Digest != req.ExpectedDigest || image.Arch != runtime.GOARCH {
				t.Fatalf("imported %s for %s, want %s for %s", image.Digest, image.Arch, req.ExpectedDigest, runtime.GOARCH)
			}
			guest := image.DefaultGuest
			if guest.Env["MODE"] != "test=1" || guest.Workdir != "/app" || guest.User != "1000" {
				t.Errorf("lost OCI defaults: %+v", guest)
			}
			layout := manager.Layout()
			checkEmptyImportDir(t, layout.StagingDir())
			meta := image.Meta
			data := os.DirFS(layout.DataDir)
			checkImportFile(t, data, meta.KernelPath, "kernel")
			checkImportFile(t, data, meta.InitramfsPath, "initramfs")
			checkNativeImage(t, layout.DataDir, meta)
			root := fixture.openRoot(t, data, meta)
			checkImportFile(t, root, "app/base", baseContents)
			checkImportFile(t, root, "app/version", upperContents)
			checkImportFile(t, root, "cache/.keep", "new")
			target, err := fs.ReadLink(root, "var/lib/dbus/machine-id")
			checkImport(t, err)
			if filepath.IsAbs(target) || filepath.Clean(filepath.Join("var/lib/dbus", target)) != "etc/machine-id" {
				t.Fatalf("guest link escaped: %q", target)
			}
			for _, name := range []string{
				"app/obsolete",
				"app/.wh.obsolete",
				"cache/old",
				"cache/.wh..wh..opq",
			} {
				if _, err := fs.Lstat(root, name); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("expected %s to be absent after whiteout, got %v", name, err)
				}
			}
		})
	}
}

// The native reader checks kernel-facing device slots independently of the writer.
func checkNativeImage(t *testing.T, dir string, meta ImageStorageMeta) {
	t.Helper()
	tool, err := exec.LookPath("fsck.erofs")
	if err != nil {
		return
	}
	args := []string{"--extract"}
	for _, layer := range meta.Layers {
		args = append(args, "--device="+layer.Path)
	}
	cmd := exec.CommandContext(t.Context(), tool, append(args, meta.RootEROFS)...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("fsck.erofs: %v: %s", err, out)
	}
}

func (f ociFixture) openRoot(t *testing.T, data fs.FS, meta ImageStorageMeta) fs.FS {
	t.Helper()
	if len(meta.Layers) != len(f.diffIDs) {
		t.Fatalf("got %d layer devices, want %d", len(meta.Layers), len(f.diffIDs))
	}
	open := func(path string) io.ReaderAt {
		file, err := data.Open(path)
		checkImport(t, err)
		t.Cleanup(func() {
			checkImport(t, file.Close())
		})
		return file.(io.ReaderAt)
	}
	devices := make([]io.ReaderAt, len(meta.Layers))
	for i, layer := range meta.Layers {
		if layer.DiffID != f.diffIDs[i] {
			t.Fatalf("layer %d has diff ID %s, want %s", i, layer.DiffID, f.diffIDs[i])
		}
		devices[i] = open(layer.Path)
	}
	root, err := erofs.Open(open(meta.RootEROFS), erofs.WithExtraDevices(devices...))
	checkImport(t, err)
	return root
}

func TestImportImageRejectsUnsafePaths(t *testing.T) {
	fixture := newOCIImage(t, nil)
	for _, entry := range []tar.Header{
		{
			Name:     "device",
			Typeflag: tar.TypeChar,
		},
		{
			Name:     "../escape",
			Typeflag: tar.TypeReg,
		},
		{
			Name:     "symlink",
			Typeflag: tar.TypeSymlink,
			Linkname: "../escape",
		},
		{
			Name:     "hardlink",
			Typeflag: tar.TypeLink,
			Linkname: "../escape",
		},
	} {
		t.Run("archive/"+filepath.Base(entry.Name), func(t *testing.T) {
			checkImportRejected(t, fixture.archive(t, &entry), UnpackConfig{})
		})
		t.Run("layer/"+filepath.Base(entry.Name), func(t *testing.T) {
			checkImportRejected(t, newOCIImage(t, &entry).layout, UnpackConfig{})
		})
	}
}

func TestImportImageRejectsDigestMismatchAndLimits(t *testing.T) {
	fixture := newOCIImage(t, nil)
	archive := fixture.archive(t, nil)
	t.Run("manifest digest", func(t *testing.T) {
		req := archive
		req.ExpectedDigest = fixture.diffIDs[0]
		checkImportRejected(t, req, UnpackConfig{})
	})
	t.Run("config blob digest", func(t *testing.T) {
		image := newOCIImage(t, nil)
		data, err := os.ReadFile(image.configPath)
		checkImport(t, err)
		// Preserve valid JSON and descriptor size, changing only the blob digest.
		data = bytes.Replace(data, []byte("MODE=test=1"), []byte("MODE=test=2"), 1)
		checkImport(t, os.WriteFile(image.configPath, data, 0o600))
		checkImportRejected(t, image.layout, UnpackConfig{})
	})
	t.Run("layer digest", func(t *testing.T) {
		image := newOCIImage(t, nil)
		path := filepath.Join(image.layout.SourcePath, "blobs/sha256", strings.TrimPrefix(image.diffIDs[0], "sha256:"))
		data, err := os.ReadFile(path)
		checkImport(t, err)
		data = bytes.Replace(data, []byte("kernel"), []byte("broken"), 1)
		checkImport(t, os.WriteFile(path, data, 0o600))
		checkImportRejected(t, image.layout, UnpackConfig{})
	})
	t.Run("archive bytes", func(t *testing.T) {
		checkImportRejected(t, archive, UnpackConfig{
			MaxArchiveBytes: 1024,
		})
	})
	t.Run("gzip expansion", func(t *testing.T) {
		checkImportRejected(t, fixture.layout, UnpackConfig{
			MaxExtractedBytes: 32 << 10,
		})
	})
	t.Run("archive entry count", func(t *testing.T) {
		checkImportRejected(t, archive, UnpackConfig{
			MaxEntries: 2,
		})
	})
	t.Run("cumulative layer entries", func(t *testing.T) {
		// Each layer fits separately. The upper layer must inherit the spent budget.
		checkImportRejected(t, fixture.layout, UnpackConfig{
			MaxEntries: 13,
		})
	})
}

func checkImportRejected(t *testing.T, req ImportImageRequest, limits UnpackConfig) {
	t.Helper()
	manager, err := NewHostManager(Config{
		DataDir: importTempDir(t),
		Unpack:  limits,
	})
	checkImport(t, err)
	if _, err := manager.ImportImage(t.Context(), req); err == nil {
		t.Error("unsafe image import succeeded")
	}
	layout := manager.Layout()
	checkEmptyImportDir(t, layout.StagingDir())
	checkEmptyImportDir(t, layout.ImagesDir())
	checkEmptyImportDir(t, layout.LayersDir())
}

func checkEmptyImportDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	checkImport(t, err)
	if len(entries) != 0 {
		t.Errorf("unexpected import residue in %s: %v", dir, entries)
	}
}

func checkImportFile(t *testing.T, data fs.FS, name, want string) {
	t.Helper()
	got, err := fs.ReadFile(data, name)
	checkImport(t, err)
	if string(got) != want {
		t.Errorf("%s has unexpected contents (got %d bytes, want %d)", name, len(got), len(want))
	}
}

// Both payloads span multiple blocks so reads exercise each external device.
var (
	baseContents  = strings.Repeat("base", 2048)
	upperContents = strings.Repeat("upper", 16384)
)

type ociFixture struct {
	layout     ImportImageRequest
	configPath string
	diffIDs    []string
}

type ociDescriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int    `json:"size"`
}

func newOCIImage(t *testing.T, unsafeEntry *tar.Header) ociFixture {
	t.Helper()
	dir := importTempDir(t)
	checkImport(t, os.MkdirAll(filepath.Join(dir, "blobs/sha256"), 0o700))
	checkImport(t, os.WriteFile(filepath.Join(dir, "oci-layout"), []byte(`{"imageLayoutVersion":"1.0.0"}`), 0o600))
	base := importLayer(t, map[string]string{
		"boot/vmlinux":   "kernel",
		"boot/initramfs": "initramfs",
		"app/base":       baseContents,
		"app/obsolete":   "remove",
		"app/version":    "old",
		"cache/old":      "stale",
	}, &tar.Header{
		Name:     "var/lib/dbus/machine-id",
		Typeflag: tar.TypeSymlink,
		Linkname: "/etc/machine-id",
	})
	upper := importLayer(t, map[string]string{
		"app/.wh.obsolete":   "",
		"cache/.keep":        "new",
		"cache/.wh..wh..opq": "",
		"app/version":        upperContents,
	}, unsafeEntry)
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	_, err := gz.Write(upper)
	checkImport(t, err)
	checkImport(t, gz.Close())
	diffIDs := []string{importDigest(base), importDigest(upper)}
	config := importJSON(t, map[string]any{
		"architecture": runtime.GOARCH,
		"os":           "linux",
		"config": map[string]any{
			"Env":        []string{"MODE=test=1"},
			"WorkingDir": "/app",
			"User":       "1000",
		},
		"rootfs": map[string]any{
			"type":     "layers",
			"diff_ids": diffIDs,
		},
	})
	const prefix = "application/vnd.oci.image."
	configDesc := importBlob(t, dir, prefix+"config.v1+json", config)
	manifest := importJSON(t, map[string]any{
		"schemaVersion": 2,
		"mediaType":     prefix + "manifest.v1+json",
		"config":        configDesc,
		"layers": []ociDescriptor{
			importBlob(t, dir, prefix+"layer.v1.tar", base),
			importBlob(t, dir, prefix+"layer.v1.tar+gzip", compressed.Bytes()),
		},
	})
	desc := importBlob(t, dir, prefix+"manifest.v1+json", manifest)
	index := importJSON(t, map[string]any{
		"schemaVersion": 2,
		"manifests":     []ociDescriptor{desc},
	})
	checkImport(t, os.WriteFile(filepath.Join(dir, "index.json"), index, 0o600))
	return ociFixture{
		layout: ImportImageRequest{
			Kind:           ImageSourceLayout,
			SourcePath:     dir,
			ExpectedDigest: desc.Digest,
		},
		configPath: configDesc.path(dir),
		diffIDs:    diffIDs,
	}
}

func importLayer(t *testing.T, files map[string]string, unsafeEntry *tar.Header) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	for _, name := range slices.Sorted(maps.Keys(files)) {
		body := files[name]
		checkImport(t, w.WriteHeader(&tar.Header{
			Name: name,
			Mode: 0o644,
			Size: int64(len(body)),
		}))
		_, err := io.WriteString(w, body)
		checkImport(t, err)
	}
	if unsafeEntry != nil {
		checkImport(t, w.WriteHeader(unsafeEntry))
	}
	checkImport(t, w.Close())
	return buf.Bytes()
}

func (f ociFixture) archive(t *testing.T, unsafeEntry *tar.Header) ImportImageRequest {
	t.Helper()
	path := filepath.Join(importTempDir(t), "image.tar")
	file, err := os.Create(path)
	checkImport(t, err)
	w := tar.NewWriter(file)
	checkImport(t, w.AddFS(os.DirFS(f.layout.SourcePath)))
	if unsafeEntry != nil {
		checkImport(t, w.WriteHeader(unsafeEntry))
	}
	checkImport(t, w.Close())
	checkImport(t, file.Close())
	return ImportImageRequest{
		Kind:           ImageSourceArchive,
		SourcePath:     path,
		ExpectedDigest: f.layout.ExpectedDigest,
	}
}

func importBlob(t *testing.T, dir, mediaType string, data []byte) ociDescriptor {
	t.Helper()
	desc := ociDescriptor{
		MediaType: mediaType,
		Digest:    importDigest(data),
		Size:      len(data),
	}
	checkImport(t, os.WriteFile(desc.path(dir), data, 0o600))
	return desc
}

func (d ociDescriptor) path(dir string) string {
	return filepath.Join(dir, "blobs/sha256", strings.TrimPrefix(d.Digest, "sha256:"))
}

func importDigest(data []byte) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(data))
}

func importJSON(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	checkImport(t, err)
	return data
}

func importTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.Abs(t.TempDir())
	checkImport(t, err)
	return dir
}

func checkImport(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
