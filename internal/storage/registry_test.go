package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

func serveRegistry(t *testing.T, handler http.HandlerFunc) (Config, ImportImageRequest) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	host := server.Listener.Addr().String()
	ref, err := types.ParseImageRef(host + "/team/base:current")
	checkImport(t, err)
	return Config{
		DataDir: importTempDir(t),
		Registry: RegistryConfig{
			AllowedRegistries:           []string{host + "/team"},
			AllowedPrivateRegistries:    []string{host},
			AllowedPrivateCIDRs:         []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")},
			AllowInsecureHTTPRegistries: []string{host},
		},
	}, ImportImageRequest{
		Kind: ImageSourceRegistry,
		Ref:  ref,
	}
}

func registryFixture(t *testing.T, f ociFixture) (map[string][]byte, manifest) {
	t.Helper()
	files := map[string][]byte{}
	load := func(digest string) []byte {
		data, err := os.ReadFile(filepath.Join(f.layout.SourcePath, "blobs/sha256", strings.TrimPrefix(digest, "sha256:")))
		checkImport(t, err)
		return data
	}
	body := load(f.layout.ExpectedDigest)
	var m manifest
	checkImport(t, json.Unmarshal(body, &m))
	files["manifests/current"] = body
	files["manifests/"+f.layout.ExpectedDigest] = body
	for _, d := range append(m.Layers, m.Config) {
		files["blobs/"+d.Digest] = load(d.Digest)
	}
	return files, m
}

func addRegistryIndex(t *testing.T, f ociFixture, files map[string][]byte) string {
	t.Helper()
	leaf := descriptor{
		MediaType: MediaTypeOCIManifest,
		Digest:    f.layout.ExpectedDigest,
		Size:      int64(len(files["manifests/current"])),
		Platform: &ociPlatform{
			OS:           "linux",
			Architecture: runtime.GOARCH,
		},
	}
	attestation := leaf
	attestation.Digest = importDigest([]byte("attestation"))
	attestation.Annotations = map[string]string{
		AnnotationDockerReferenceType: AttestationManifestType,
	}
	nested := importJSON(t, ociIndex{
		SchemaVersion: 2,
		MediaType:     MediaTypeOCIIndex,
		Manifests:     []descriptor{attestation, leaf},
	})
	parent := descriptor{
		MediaType: MediaTypeOCIIndex,
		Size:      int64(len(nested)),
		Digest:    importDigest(nested),
	}
	files["manifests/"+parent.Digest] = nested
	index := importJSON(t, ociIndex{
		SchemaVersion: 2,
		MediaType:     MediaTypeDockerManifestList,
		Manifests:     []descriptor{parent},
	})
	files["manifests/"+importDigest(index)] = index
	return importDigest(index)
}

func TestRegistryPullAndReuse(t *testing.T) {
	f := zstdImage(t, mediaTypeOCILayerTarZstd, false)
	files, m := registryFixture(t, f)
	pin := addRegistryIndex(t, f, files)
	var downloads atomic.Int32
	cfg, req := serveRegistry(t, func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/v2/team/base/")
		data, ok := files[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if key == "blobs/"+m.Layers[0].Digest || key == "blobs/"+m.Layers[1].Digest {
			downloads.Add(1)
		}
		w.Header().Set("Docker-Content-Digest", importDigest(data))
		_, _ = w.Write(data)
	})
	req.Ref.Digest = pin
	manager, err := NewHostManager(cfg)
	checkImport(t, err)
	image, err := stageAndCommitImage(t.Context(), manager, req)
	checkImport(t, err)
	if image.Digest != f.layout.ExpectedDigest || downloads.Load() != 2 {
		t.Fatal("pull did not materialize the selected platform")
	}
	root := f.openRoot(t, os.DirFS(cfg.DataDir), image.Meta)
	checkImportFile(t, root, "app/version", upperContents)
	scratch := importTempDir(t)
	staged, err := manager.stageRegistryImage(t.Context(), req, scratch)
	checkImport(t, err)
	if len(staged.PreseededLayers) != 2 {
		t.Fatal("missing cached layers")
	}
	for _, id := range f.diffIDs {
		path, err := manager.layout.LayerPath(id)
		checkImport(t, err)
		original, err := os.Stat(path)
		checkImport(t, err)
		clone, err := os.Stat(filepath.Join(scratch, id+".erofs"))
		checkImport(t, err)
		if os.SameFile(original, clone) || clone.Mode().Perm() != 0o440 {
			t.Fatal("worker received writable or shared layer inode")
		}
	}
	_, err = stageAndCommitImage(t.Context(), manager, req)
	checkImport(t, err)
	if downloads.Load() != 2 {
		t.Fatal("cached layer fetched again")
	}
	checkEmptyImportDir(t, manager.layout.StagingDir())
	checkImport(t, manager.RemoveImage(context.Background(), image.Digest, f.diffIDs))
}

func requireRegistryError(t *testing.T, cfg Config, req ImportImageRequest, code types.ErrorCode) {
	t.Helper()
	manager, err := NewHostManager(cfg)
	checkImport(t, err)
	_, err = stageAndCommitImage(t.Context(), manager, req)
	if e, ok := types.AsDomainError(err); !ok || e.Code != code {
		t.Fatalf("want %s, got %v", code, err)
	}
	checkEmptyImportDir(t, manager.layout.StagingDir())
	checkEmptyImportDir(t, manager.layout.ImagesDir())
	checkEmptyImportDir(t, manager.layout.LayersDir())
}

func TestRegistryFailureClasses(t *testing.T) {
	for status, code := range map[int]types.ErrorCode{
		401: types.ErrCodeForbidden,
		403: types.ErrCodeForbidden,
		404: types.ErrCodeNotFound,
		429: types.ErrCodeUnavailable,
		503: types.ErrCodeUnavailable,
	} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			cfg, req := serveRegistry(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
			})
			requireRegistryError(t, cfg, req, code)
		})
	}
}

func TestRegistryBeforeLayerDownload(t *testing.T) {
	f := newOCIImage(t, nil)
	files, m := registryFixture(t, f)
	for _, fault := range []string{"prefix", "digest", "size", "metadata", "budget", "arch", "config"} {
		t.Run(fault, func(t *testing.T) {
			cfg, req := serveRegistry(t, func(w http.ResponseWriter, r *http.Request) {
				path := strings.TrimPrefix(r.URL.Path, "/v2/team/base/")
				if path != "manifests/current" && path != "blobs/"+m.Config.Digest {
					t.Errorf("unexpected layer read %s", path)
				}
				body := files[path]
				if strings.HasPrefix(path, "blobs/") {
					switch fault {
					case "size":
						body = body[:len(body)-1]
					case "config":
						body = append([]byte(" "), body[1:]...)
					}
				}
				_, _ = w.Write(body)
			})
			code := types.ErrCodeInvalidInput
			switch fault {
			case "prefix":
				req.Ref.Repository = "team2/base"
			case "digest":
				req.ExpectedDigest = importDigest(nil)
			case "metadata":
				cfg.Registry.MaxMetadataBytes = int64(len(files["manifests/current"])) - 1
			case "budget":
				cfg.Registry.MaxCompressedPullBytes = m.Config.Size + int64(len(files["manifests/current"])) + m.Layers[0].Size - 1
			case "arch":
				cfg.HostArch = "other"
				code = types.ErrCodeIncompatible
			}
			requireRegistryError(t, cfg, req, code)
		})
	}
}

func TestRegistryStallCancelsResponse(t *testing.T) {
	stopped := make(chan struct{})
	cfg, req := serveRegistry(t, func(w http.ResponseWriter, r *http.Request) {
		defer close(stopped)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tick.C:
				_, _ = w.Write([]byte("x"))
				w.(http.Flusher).Flush()
			}
		}
	})
	cfg.Registry.StallWindow = 150 * time.Millisecond
	cfg.Registry.PullTimeout = 5 * time.Second
	start := time.Now()
	requireRegistryError(t, cfg, req, types.ErrCodeUnavailable)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("registry body did not close")
	}
	if time.Since(start) >= cfg.Registry.PullTimeout {
		t.Fatal("slow response consumed the entire pull deadline")
	}
}
