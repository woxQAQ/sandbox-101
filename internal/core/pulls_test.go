package core

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func TestMain(m *testing.M) {
	if handled, code := storage.MaybeRunUnpackWorker(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	os.Exit(m.Run())
}

// Two manifests share one real layer. Moving the tag must replace only the
// lookup, never the image identity of a sandbox that has already booted.
type pullRegistry struct {
	ref       string
	manifests [2][]byte
	blobs     map[string][]byte
	layer     string
	current   atomic.Int32
	probes    atomic.Int32
	downloads atomic.Int32
	entered   chan struct{}
	resume    chan struct{}
	release   func()
	fail      atomic.Bool
}

func pullDigest(data []byte) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(data))
}

func newPullRegistry(t *testing.T, h *lifecycleHost) *pullRegistry {
	t.Helper()
	r := &pullRegistry{
		blobs:   make(map[string][]byte),
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
	r.release = sync.OnceFunc(func() {
		close(r.resume)
	})
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	for _, name := range []string{"boot/initramfs", "boot/vmlinux"} {
		sourceOK(t, w.WriteHeader(&tar.Header{
			Name: name,
			Mode: 0o644,
			Size: 4,
		}))
		_, err := w.Write([]byte("boot"))
		sourceOK(t, err)
	}
	sourceOK(t, w.Close())
	r.layer = pullDigest(buf.Bytes())
	r.blobs[r.layer] = buf.Bytes()
	for i := range r.manifests {
		config := fmt.Appendf(nil, `{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[%q]},"config":{"Env":["VERSION=%d"]}}`, r.layer, i)
		key := pullDigest(config)
		r.blobs[key] = config
		r.manifests[i] = fmt.Appendf(nil, `{"schemaVersion":2,"config":{"digest":%q,"size":%d},"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar","digest":%q,"size":%d}]}`, key, len(config), r.layer, buf.Len())
	}
	server := httptest.NewServer(r)
	t.Cleanup(server.Close)
	t.Cleanup(r.release)
	host := server.Listener.Addr().String()
	r.ref = host + "/team/app"
	manager, err := storage.NewHostManager(storage.Config{
		DataDir:        h.Layout().DataDir,
		MkfsExt4Binary: lifecycleMkfs(t),
		HostArch:       "amd64",
		Registry: storage.RegistryConfig{
			AllowedPrivateRegistries:    []string{host},
			AllowInsecureHTTPRegistries: []string{host},
			AllowedPrivateCIDRs:         []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")},
		},
	})
	sourceOK(t, err)
	h.HostManager = manager
	h.service.cfg.ImageImportReserveBytes = 1 << 20
	t.Cleanup(func() {
		for _, m := range r.manifests {
			sourceOK(t, h.RemoveImage(context.Background(), pullDigest(m), []string{r.layer}))
		}
	})
	return r
}

func (r *pullRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if strings.Contains(req.URL.Path, "/manifests/") {
		r.probes.Add(1)
		_, _ = w.Write(r.manifests[r.current.Load()])
		return
	}
	_, id, _ := strings.Cut(req.URL.Path, "/blobs/")
	if id == r.layer {
		if r.downloads.Add(1) == 1 {
			close(r.entered)
		}
		select {
		case <-r.resume:
		case <-req.Context().Done():
			return
		}
		if r.fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
	}
	_, _ = w.Write(r.blobs[id])
}

func TestCreatePullFailureAndTagRefresh(t *testing.T) {
	s, h, req := newLifecycle(t)
	r := newPullRegistry(t, h)
	ctx := t.Context()
	req.Source.ID = r.ref
	_, err := s.CreateSandbox(ctx, "a", "create", req)
	sourceCode(t, err, types.ErrCodeInvalidInput)
	if r.probes.Load() != 0 {
		t.Fatal("disabled create reached registry")
	}
	s.cfg.Pull.AllowCreatePull = true
	r.fail.Store(true)
	r.release()
	before := s.ledger.Snapshot()
	_, err = s.CreateSandbox(ctx, "a", "create", req)
	sourceCode(t, err, types.ErrCodeUnavailable)
	page, err := s.ListSandboxes(ctx, "a", types.ListSandboxesRequest{})
	sourceOK(t, err)
	if len(page.Sandboxes) != 0 || s.ledger.Snapshot() != before {
		t.Fatal("failed pull retained sandbox or capacity")
	}
	sourceOK(t, s.db.ReadTx(ctx, func(tx store.Reader) error {
		_, err := tx.GetIdempotency("a", "create")
		sourceCode(t, err, types.ErrCodeNotFound)
		_, err = tx.GetImage(pullDigest(r.manifests[0]))
		sourceCode(t, err, types.ErrCodeNotFound)
		return nil
	}))
	r.fail.Store(false)
	box, err := s.CreateSandbox(ctx, "a", "create", req)
	sourceOK(t, err)
	first := pullDigest(r.manifests[0])
	if box.Source.ID != first || persistedBox(t, s, box.ID).BaseImageDigest != first {
		t.Fatal("mutable tag persisted")
	}
	r.current.Store(1)
	s.cfg.Pull.AllowCreatePull = false
	cached, err := s.CreateSandbox(ctx, "a", "cached", req)
	sourceOK(t, err)
	if cached.Source.ID != first || r.probes.Load() != 2 {
		t.Fatal("local create revalidated the tag")
	}
	admin := types.ImportImageRequest{
		Reference: r.ref + ":latest",
	}
	for range 2 {
		im, err := s.ImportImage(ctx, admin)
		sourceOK(t, err)
		if im.Digest != pullDigest(r.manifests[1]) {
			t.Fatal("admin import did not refresh tag")
		}
	}
	next, err := s.CreateSandbox(ctx, "a", "next", req)
	sourceOK(t, err)
	if next.Source.ID == first || persistedBox(t, s, box.ID).Sandbox.Source.ID != first || r.probes.Load() != 4 || r.downloads.Load() != 2 {
		t.Fatal("refresh replaced a source or re-downloaded a sealed layer")
	}
}

func TestCreatePullDoesNotSpendLeaseOrCompute(t *testing.T) {
	s, h, req := newLifecycle(t)
	r := newPullRegistry(t, h)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s.cfg.Pull.AllowCreatePull = true
	req.Source.ID = r.ref
	var elapsed atomic.Int64
	start := time.Now().UTC()
	s.cfg.Clock = func() time.Time {
		return start.Add(time.Duration(elapsed.Load()))
	}
	created := make(chan types.Sandbox, 1)
	result := make(chan error, 1)
	go func() {
		box, err := s.CreateSandbox(ctx, "a", "slow", req)
		created <- box
		result <- err
	}()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-r.entered:
	}
	hold := s.ledger.Snapshot().InFlight
	if hold.VCPUs != 0 || hold.MemoryMiB != 0 || hold.DiskBytes != s.cfg.ImageImportReserveBytes {
		t.Fatalf("unexpected hold %+v", hold)
	}
	digest := pullDigest(r.manifests[0])
	im, err := s.GetImage(ctx, digest)
	sourceOK(t, err)
	if im.State != types.ImageStateImporting {
		t.Fatal("missing durable import intent")
	}
	bare := req
	bare.Source.ID = digest
	_, err = s.CreateSandbox(ctx, "a", "bare", bare)
	sourceCode(t, err, types.ErrCodeNotFound)
	sourceCode(t, s.DeleteImage(ctx, types.DeleteImageRequest{
		Digest: digest,
	}), types.ErrCodeConflict)
	elapsed.Store(int64(15 * time.Minute))
	r.release()
	sourceOK(t, <-result)
	box := <-created
	if !box.CreatedAt.Equal(start.Add(15*time.Minute)) || !box.ExpiresAt.Equal(box.CreatedAt.Add(time.Hour)) {
		t.Fatal("pull consumed the sandbox lease")
	}
}
