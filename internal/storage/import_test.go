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

func stageAndCommitImage(ctx context.Context, m *HostManager, req ImportImageRequest) (image ImageArtifact, err error) {
	s, err := m.StageImage(ctx, req)
	if err != nil {
		return image, err
	}
	defer func() {
		err = errors.Join(err, s.Close())
	}()
	if err := s.Commit(ctx); err != nil {
		return image, err
	}
	return s.Artifact(), nil
}

func checkImportRejected(t *testing.T, req ImportImageRequest, limits UnpackConfig) {
	t.Helper()
	manager, err := NewHostManager(Config{
		DataDir: importTempDir(t),
		Unpack:  limits,
	})
	checkImport(t, err)
	if _, err := stageAndCommitImage(t.Context(), manager, req); err == nil {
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
