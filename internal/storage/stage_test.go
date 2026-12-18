package storage

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func TestResolvedImportPinsVerifiedMetadata(t *testing.T) {
	f := newOCIImage(t, nil)
	files, manifest := registryFixture(t, f)
	files["manifests/current"] = files["manifests/"+addRegistryIndex(t, f, files)]
	var resolved atomic.Bool
	var downloads atomic.Int32
	cfg, req := serveRegistry(t, func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/v2/team/base/")
		layer := strings.HasPrefix(key, "blobs/") && key != "blobs/"+manifest.Config.Digest
		if layer != resolved.Load() {
			t.Errorf("unexpected transfer %q", key)
			http.NotFound(w, r)
			return
		}
		if layer {
			downloads.Add(1)
		}
		_, _ = w.Write(files[key])
	})
	m, err := NewHostManager(cfg)
	checkImport(t, err)
	probe, err := m.ResolveRemoteDigest(t.Context(), req)
	checkImport(t, err)
	resolved.Store(true)
	if probe.Digest != f.layout.ExpectedDigest || probe.Arch != runtime.GOARCH {
		t.Fatalf("wrong platform resolution: %+v", probe)
	}
	checkEmptyImportDir(t, m.layout.StagingDir())
	req.Resolved = &probe
	req.ExpectedDigest = probe.Digest
	other, wrongPin, forged := req, req, req
	other.Ref.Tag = "other"
	wrongPin.ExpectedDigest = f.diffIDs[0]
	tampered := probe
	tampered.Digest = wrongPin.ExpectedDigest
	forged.Resolved, forged.ExpectedDigest = &tampered, tampered.Digest
	for _, invalid := range []ImportImageRequest{other, wrongPin, forged} {
		_, err := m.StageImage(t.Context(), invalid)
		if e, ok := types.AsDomainError(err); !ok || e.Code != types.ErrCodeInvalidInput {
			t.Fatalf("invalid resolution accepted or misclassified: %v", err)
		}
	}
	s, err := m.StageImage(t.Context(), req)
	checkImport(t, err)
	image := s.Artifact
	if downloads.Load() != int32(len(f.diffIDs)) {
		t.Fatalf("unexpected number of layer downloads: %d", downloads.Load())
	}
	if image.Digest != probe.Digest || image.Arch != probe.Arch || image.DefaultGuest.Env["MODE"] != "test=1" || len(image.Meta.Layers) != len(f.diffIDs) {
		t.Fatalf("incomplete staged image: %+v", image)
	}
	checkEmptyImportDir(t, m.layout.LayersDir())
	if _, err := os.Lstat(filepath.Join(cfg.DataDir, image.Meta.RootEROFS)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("root visible before publication: %v", err)
	}
	_, err = s.Commit(t.Context())
	checkImport(t, err)
	checkImport(t, s.Abort())
	checkImport(t, s.Abort())
	checkEmptyImportDir(t, m.layout.StagingDir())
	checkStagedSize(t, cfg.DataDir, image)
	root := f.openRoot(t, os.DirFS(cfg.DataDir), image.Meta)
	checkImportFile(t, root, "app/version", upperContents)
	checkImport(t, m.RemoveImage(t.Context(), image.Digest, f.diffIDs))
}

func checkStagedSize(t *testing.T, dir string, image ImageArtifact) {
	t.Helper()
	size := func(path string) uint64 {
		info, err := os.Lstat(filepath.Join(dir, path))
		checkImport(t, err)
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0o400 {
			t.Fatalf("unsealed %s", path)
		}
		return uint64(info.Size())
	}
	meta := image.Meta
	total := size(meta.RootEROFS) + size(meta.KernelPath) + size(meta.InitramfsPath)
	for _, layer := range meta.Layers {
		if layer.SizeBytes != size(layer.Path) {
			t.Fatalf("stale layer size: %+v", layer)
		}
		total += layer.SizeBytes
	}
	if image.SizeBytes != total {
		t.Fatalf("reserved %d bytes, published %d", image.SizeBytes, total)
	}
}

func TestOverlappingStagesSurviveCollection(t *testing.T) {
	f := newOCIImage(t, nil)
	m, err := NewHostManager(Config{
		DataDir: importTempDir(t),
	})
	checkImport(t, err)
	stage := func() *StagedImage {
		s, err := m.StageImage(t.Context(), f.layout)
		checkImport(t, err)
		return s
	}
	first, second := stage(), stage()
	image, err := first.Commit(t.Context())
	checkImport(t, err)
	checkImport(t, first.Abort())
	path := filepath.Join(m.layout.DataDir, image.Meta.Layers[0].Path)
	before, err := os.Stat(path)
	checkImport(t, err)
	_, err = second.Commit(t.Context())
	checkImport(t, err)
	checkImport(t, second.Abort())
	after, err := os.Stat(path)
	checkImport(t, err)
	if !os.SameFile(before, after) {
		t.Fatal("overlapping import replaced a shared layer")
	}
	third := stage()
	checkImport(t, m.RemoveImage(t.Context(), image.Digest, f.diffIDs))
	_, err = third.Commit(t.Context())
	checkImport(t, err)
	checkImport(t, third.Abort())
	root := f.openRoot(t, os.DirFS(m.layout.DataDir), image.Meta)
	checkImportFile(t, root, "app/base", baseContents)
	checkImport(t, m.RemoveImage(t.Context(), image.Digest, f.diffIDs))
	checkEmptyImportDir(t, m.layout.StagingDir())
}

func TestCanceledPublicationRetainsPrivateStageUntilAbort(t *testing.T) {
	f := newOCIImage(t, nil)
	m, err := NewHostManager(Config{
		DataDir: importTempDir(t),
	})
	checkImport(t, err)
	s, err := m.StageImage(t.Context(), f.layout)
	checkImport(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Commit(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled publication returned %v", err)
	}
	checkEmptyImportDir(t, m.layout.LayersDir())
	if _, err := os.Stat(s.scratch); err != nil {
		t.Fatalf("Commit reclaimed scratch under the catalog lock: %v", err)
	}
	checkImport(t, s.Abort())
	checkImport(t, s.Abort())
	checkEmptyImportDir(t, m.layout.ImagesDir())
	checkEmptyImportDir(t, m.layout.StagingDir())
}

func TestStageRejectsCatalogChanges(t *testing.T) {
	f := newOCIImage(t, nil)
	m, err := NewHostManager(Config{
		DataDir: importTempDir(t),
	})
	checkImport(t, err)
	image, err := m.ImportImage(t.Context(), f.layout)
	checkImport(t, err)
	s, err := m.StageImage(t.Context(), f.layout)
	checkImport(t, err)
	kernel := filepath.Join(m.layout.DataDir, image.Meta.KernelPath)
	checkImport(t, os.Chmod(kernel, 0o600))
	checkImport(t, os.WriteFile(kernel, []byte("broken"), 0o600))
	checkImport(t, os.Chmod(kernel, 0o400))
	if _, err := s.Commit(t.Context()); err == nil {
		t.Fatal("reused modified kernel")
	}
	checkImport(t, s.Abort())
	if _, err := m.StageImage(t.Context(), f.layout); err == nil {
		t.Fatal("staged conflicting kernel")
	}
	checkImportFile(t, os.DirFS(m.layout.DataDir), image.Meta.KernelPath, "broken")
	checkImport(t, m.RemoveImage(t.Context(), image.Digest, f.diffIDs))
	s, err = m.StageImage(t.Context(), f.layout)
	checkImport(t, err)
	layer := filepath.Join(m.layout.DataDir, image.Meta.Layers[1].Path)
	checkImport(t, os.Symlink(f.configPath, layer))
	if _, err := s.Commit(t.Context()); err == nil {
		t.Fatal("published through a symlink")
	}
	checkImport(t, s.Abort())
	if target, err := os.Readlink(layer); err != nil || target != f.configPath {
		t.Fatal("replaced existing symlink")
	}
	checkImport(t, os.Remove(layer))
	checkEmptyImportDir(t, m.layout.LayersDir())
	checkEmptyImportDir(t, m.layout.ImagesDir())
	checkEmptyImportDir(t, m.layout.StagingDir())
}
