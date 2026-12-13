package image

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/sync/errgroup"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/registry"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/test/oci"
)

type registryFixture struct {
	t        *testing.T
	layout   string
	requests atomic.Int32
	corrupt  atomic.Bool
}

func (f *registryFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	f.requests.Add(1)
	prefix := "/v2/library/guest/"
	if req.URL.Host != "registry-1.docker.io" || !strings.HasPrefix(req.URL.Path, prefix) {
		f.t.Errorf("unexpected registry request %s", req.URL)
	}
	file := "index.json"
	media := v1.MediaTypeImageIndex
	if req.URL.Path != prefix+"manifests/latest" {
		file = "blobs/sha256/" + strings.TrimPrefix(filepath.Base(req.URL.Path), "sha256:")
		media = v1.MediaTypeImageManifest
	}
	data, err := os.ReadFile(filepath.Join(f.layout, file))
	if err != nil {
		return nil, err
	}
	if f.corrupt.Load() && strings.Contains(req.URL.Path, "/blobs/") {
		data[0] ^= 1
	}
	return &http.Response{
		StatusCode: 200,
		Request:    req,
		Header: http.Header{
			"Content-Type": {media},
		},
		Body:          io.NopCloser(bytes.NewReader(data)),
		ContentLength: int64(len(data)),
	}, nil
}

func setRegistryTransport(svc *Service, transport http.RoundTripper, bodyWindow time.Duration) {
	client := registry.NewClient(registry.Options{
		Transport:  transport,
		BodyWindow: bodyWindow,
	})
	svc.openRegistry = func(name string) (RemoteRepository, error) {
		return client.Open(name)
	}
}

func newPullService(t *testing.T) *Service {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state"), true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})
	life := syncx.NewLifetime(t.Context())
	client := registry.NewClient(registry.Options{})
	return NewService(st.Handle(), Dependencies{
		Lifetime:      life,
		AdmissionGate: syncx.NewAdmissionGate(life),
		HostDiskUsage: func(context.Context, store.DBTX) (int64, error) {
			return 0, nil
		},
		OpenRegistry: func(name string) (RemoteRepository, error) {
			return client.Open(name)
		},
	}, Options{})
}

func TestRegistryRedirectPolicyAndTransportFailure(t *testing.T) {
	svc := newPullService(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://registry.invalid/manifest", http.StatusFound)
	}))
	defer server.Close()
	setRegistryTransport(svc, registry.PublicHTTPS(server.Client().Transport.(*http.Transport)), 0)
	name := server.Listener.Addr().String() + "/guest:v1"
	if _, err := svc.Resolve(t.Context(), "a", name); !errors.Is(err, ErrIncompatible) || errs.IsTemporary(err) {
		t.Fatalf("HTTP downgrade should be permanent: %v", err)
	}
	server.Close()
	if _, err := svc.Resolve(t.Context(), "a", name); !errs.IsTemporary(err) {
		t.Fatalf("connection failure should be retryable: %v", err)
	}
}

func TestRegistryMissPublishesVerifiedHostImageOnce(t *testing.T) {
	oci.RequireEROFS(t)
	layout, layers, digest := oci.LayeredLayout(t)
	svc := newPullService(t)
	fixture := &registryFixture{
		t:      t,
		layout: layout,
	}
	setRegistryTransport(svc, fixture, 0)
	fixture.corrupt.Store(true)
	if _, err := svc.Resolve(t.Context(), "a", "guest"); err == nil {
		t.Fatal("accepted corrupt registry blob")
	}
	fixture.corrupt.Store(false)
	fixture.requests.Store(0)
	var group errgroup.Group
	for _, name := range []string{"guest", "guest:latest", "docker.io/library/guest:latest"} {
		group.Go(func() error {
			got, err := svc.Resolve(t.Context(), "a", name)
			if err == nil && got != digest {
				t.Errorf("%s resolved to %s, want %s", name, got, digest)
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Resolve(t.Context(), "a", "guest@"+digest); err != nil {
		t.Fatal(err)
	}
	if got := fixture.requests.Load(); int(got) != 3+len(layers) {
		t.Fatalf("expected one index, manifest, config and %d layers, got %d requests", len(layers), got)
	}
	if _, err := LoadVerifiedManifest(t.Context(), svc.database, svc.directory, digest); err != nil {
		t.Fatal(err)
	}
}
