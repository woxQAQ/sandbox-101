package image

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/internal/registry"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/test/oci"
	"github.com/woxQAQ/silo/types"
)

func TestRegistrySlowDripDoesNotBlockOtherTenants(t *testing.T) {
	svc := newPullService(t)
	started := make(chan struct{})
	var writes atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v2/slow/") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
		w.Header().Set("Content-Length", "65536")
		w.Header().Set("Docker-Content-Digest", digest.FromString("slow").String())
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		close(started)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if _, err := io.WriteString(w, " "); err != nil {
					return
				}
				writes.Add(1)
				w.(http.Flusher).Flush()
			}
		}
	}))
	defer server.Close()
	setRegistryTransport(svc, registry.PublicHTTPS(server.Client().Transport.(*http.Transport)), 100*time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	host := server.Listener.Addr().String()
	done := make(chan error, 1)
	go func() {
		_, err := svc.Resolve(ctx, "a", host+"/slow:v1")
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("slow request never started: %v", err)
	}
	if _, err := svc.Resolve(ctx, "a", host+"/other:v1"); !errors.Is(err, ErrCapacityExhausted) {
		t.Fatalf("same tenant took a second slot: %v", err)
	}
	if _, err := svc.Resolve(ctx, "b", host+"/fast:v1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("second tenant could not reach registry: %v", err)
	}
	select {
	case err := <-done:
		t.Fatalf("second tenant waited for the slow transfer: %v", err)
	default:
	}
	if err := <-done; !errors.Is(err, registry.ErrStalled) || !errs.IsTemporary(err) || writes.Load() < 2 {
		t.Fatalf("expected retryable slow drip timeout after repeated writes, got %v (%d writes)", err, writes.Load())
	}
}

func TestSharedPullSurvivesCallerCancellation(t *testing.T) {
	svc := newPullService(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	leader, disconnect := context.WithCancel(ctx)
	defer disconnect()
	started, resume := make(chan struct{}), make(chan struct{})
	setRegistryTransport(svc, stagingTransport(func(r *http.Request) (*http.Response, error) {
		close(started)
		select {
		case <-r.Context().Done():
			return nil, r.Context().Err()
		case <-resume:
			return &http.Response{
				Request:    r,
				StatusCode: http.StatusNotFound,
				Body:       http.NoBody,
			}, nil
		}
	}), 0)
	resolve := func(ctx context.Context, tenant, name string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := svc.Resolve(ctx, tenant, name)
			done <- err
		}()
		return done
	}
	first := resolve(leader, "a", "guest")
	select {
	case <-started:
	case err := <-first:
		t.Fatalf("pull did not start: %v", err)
	}
	follower, leave := context.WithCancel(ctx)
	defer leave()
	second := resolve(follower, "b", "guest:latest")
	third := resolve(ctx, "c", "docker.io/library/guest:latest")
	for {
		svc.pulls.mu.Lock()
		call := svc.pulls.active["docker.io/library/guest:latest"]
		joined := call != nil && call.waiters == 3
		svc.pulls.mu.Unlock()
		if joined {
			break
		}
		select {
		case err := <-second:
			t.Fatalf("second tenant failed to join: %v", err)
		case err := <-third:
			t.Fatalf("third tenant failed to join: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	leave()
	if err := <-second; !errors.Is(err, context.Canceled) || !errs.IsTemporary(err) {
		t.Fatalf("follower: %v", err)
	}
	disconnect()
	if err := <-first; !errors.Is(err, context.Canceled) || !errs.IsTemporary(err) {
		t.Fatalf("initiator: %v", err)
	}
	close(resume)
	if err := <-third; !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("remaining tenant lost the registry result: %v", err)
	}
}

func TestResolveShutdownWaitsForStagingCleanup(t *testing.T) {
	svc := newPullService(t)
	started, release := make(chan struct{}), make(chan struct{})
	setRegistryTransport(svc, stagingTransport(func(r *http.Request) (*http.Response, error) {
		close(started)
		<-r.Context().Done()
		<-release
		return nil, r.Context().Err()
	}), 0)
	done := make(chan error, 1)
	go func() {
		_, err := svc.Resolve(t.Context(), "a", "guest")
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("pull did not start: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	finalized := make(chan struct{})
	err := svc.lifetime.Close(ctx, nil, func() error {
		close(finalized)
		entries, err := os.ReadDir(filepath.Join(svc.directory, stagingDir))
		if err == nil && len(entries) != 0 {
			return errors.New("persistence closed before staging cleanup")
		}
		return err
	})
	select {
	case <-finalized:
		t.Error("shutdown finalized with active registry I/O")
	default:
	}
	close(release)
	if !errors.Is(err, context.Canceled) || !errors.Is(<-done, context.Canceled) {
		t.Fatalf("expected shutdown cancellation: %v", err)
	}
	if err := svc.lifetime.Close(t.Context(), nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Resolve(t.Context(), "a", "guest"); !errors.Is(err, syncx.ErrClosing) {
		t.Fatalf("resolve after shutdown: %v", err)
	}
}

func TestConcurrentPullsShareHostHeadroom(t *testing.T) {
	svc := newPullService(t)
	const headroom = 3 << 20
	svc.safetyBytes = 1 << 20
	// Model a small disk using the actual files written by both transfers.
	svc.hostDiskUsage = func(context.Context, store.DBTX) (int64, error) {
		free, err := fsx.FreeBytes(svc.directory)
		used := fsx.DirRegularBytes(filepath.Join(svc.directory, stagingDir))
		return free - svc.safetyBytes - headroom + used, err
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	index := []byte(`{"schemaVersion":2,"manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"` + digest.FromString("manifest").String() + `","size":8}]}`)
	index = append(index, bytes.Repeat([]byte{' '}, (2<<20)-len(index))...)
	admitted, staged := make(chan struct{}), make(chan struct{})
	setRegistryTransport(svc, stagingTransport(func(r *http.Request) (*http.Response, error) {
		if !strings.HasSuffix(r.URL.Path, "/manifests/latest") {
			if strings.HasPrefix(r.URL.Path, "/v2/library/second/") {
				return nil, errors.New("second index exceeded host headroom")
			}
			close(staged)
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		if strings.HasPrefix(r.URL.Path, "/v2/library/second/") {
			close(admitted)
			select {
			case <-staged:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return &http.Response{
			Request:    r,
			StatusCode: 200,
			Header: http.Header{
				"Content-Type": {v1.MediaTypeImageIndex},
			},
			Body:          io.NopCloser(bytes.NewReader(index)),
			ContentLength: int64(len(index)),
		}, nil
	}), 0)
	second := make(chan error, 1)
	go func() {
		_, err := svc.Resolve(ctx, "b", "second")
		second <- err
	}()
	select {
	case <-admitted:
	case err := <-second:
		t.Fatalf("second pull failed before admission: %v", err)
	}
	first := make(chan error, 1)
	go func() {
		_, err := svc.Resolve(ctx, "a", "first")
		first <- err
	}()
	err := <-second
	cancel()
	if firstErr := <-first; !errors.Is(firstErr, context.Canceled) || !errors.Is(err, ErrCapacityExhausted) {
		t.Fatalf("expected only first index to fit: first=%v second=%v", firstErr, err)
	}
	if entries, err := os.ReadDir(filepath.Join(svc.directory, stagingDir)); err != nil || len(entries) != 0 {
		t.Fatalf("unexpected staging leftovers: %v %v", entries, err)
	}
}

func TestStagingDiskQueryDoesNotSerializeIndependentPulls(t *testing.T) {
	svc := newPullService(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	blocked, release := make(chan struct{}), make(chan struct{})
	var bodyStarted atomic.Bool
	svc.hostDiskUsage = func(ctx context.Context, _ store.DBTX) (int64, error) {
		if bodyStarted.CompareAndSwap(true, false) {
			close(blocked)
			select {
			case <-release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return 0, nil
	}
	setRegistryTransport(svc, stagingTransport(func(r *http.Request) (*http.Response, error) {
		if strings.HasPrefix(r.URL.Path, "/v2/library/first/") {
			bodyStarted.Store(true)
		}
		return &http.Response{
			Request:    r,
			StatusCode: 200,
			Header: http.Header{
				"Content-Type": {v1.MediaTypeImageManifest},
			},
			Body:          io.NopCloser(strings.NewReader("{}")),
			ContentLength: 2,
		}, nil
	}), 0)
	first := make(chan error, 1)
	go func() {
		_, err := svc.Resolve(ctx, "a", "first")
		first <- err
	}()
	select {
	case <-blocked:
	case err := <-first:
		t.Fatalf("first download did not reach its write check: %v", err)
	}
	_, err := svc.Resolve(ctx, "b", "second")
	close(release)
	if firstErr := <-first; !errors.Is(firstErr, ErrIncompatible) || !errors.Is(err, ErrIncompatible) {
		t.Fatalf("both requests should reach manifest validation, first=%v second=%v", firstErr, err)
	}
}

func TestRegistryNodePullLimit(t *testing.T) {
	svc := newPullService(t)
	started := make(chan struct{}, maxNodePulls)
	setRegistryTransport(svc, stagingTransport(func(r *http.Request) (*http.Response, error) {
		if strings.HasPrefix(r.URL.Path, "/v2/library/overflow/") {
			return &http.Response{
				Request:    r,
				StatusCode: http.StatusNotFound,
				Body:       http.NoBody,
			}, nil
		}
		started <- struct{}{}
		<-r.Context().Done()
		return nil, r.Context().Err()
	}), 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, maxNodePulls)
	for i := range maxNodePulls {
		name := fmt.Sprintf("guest%d", i)
		go func() {
			_, err := svc.Resolve(ctx, name, name)
			done <- err
		}()
	}
	for range maxNodePulls {
		select {
		case <-started:
		case err := <-done:
			t.Fatalf("unexpected early exit: %v", err)
		}
	}
	if _, err := svc.Resolve(ctx, "overflow", "overflow"); !errors.Is(err, ErrCapacityExhausted) {
		t.Fatalf("unexpected admission result: %v", err)
	}
	cancel()
	for range maxNodePulls {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel: %v", err)
		}
	}
	if _, err := svc.Resolve(t.Context(), "overflow", "overflow"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("retry did not reach the registry after cancellation: %v", err)
	}
}

func TestRegistryRejectsManifestBeforeBlobRequests(t *testing.T) {
	layer := v1.Descriptor{
		Digest:    digest.FromString("layer"),
		Size:      10,
		MediaType: v1.MediaTypeImageLayerGzip,
	}
	zstd := layer
	zstd.MediaType = v1.MediaTypeImageLayerZstd
	large := layer
	large.Size = 16 << 30
	for name, layers := range map[string][]v1.Descriptor{
		"empty":                  nil,
		"unsupported last layer": {layer, zstd},
		"combined size":          {layer, large},
	} {
		t.Run(name, func(t *testing.T) {
			svc := newPullService(t)
			manifest := v1.Manifest{
				Layers: layers,
				Config: v1.Descriptor{
					Digest: digest.FromString("config"),
					Size:   10,
				},
			}
			manifest.SchemaVersion = 2
			data, err := json.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
			var requests atomic.Int32
			setRegistryTransport(svc, stagingTransport(func(r *http.Request) (*http.Response, error) {
				requests.Add(1)
				return &http.Response{
					StatusCode: 200,
					Request:    r,
					Header: http.Header{
						"Content-Type": {v1.MediaTypeImageManifest},
					},
					Body:          io.NopCloser(bytes.NewReader(data)),
					ContentLength: int64(len(data)),
				}, nil
			}), 0)
			want := ErrIncompatible
			if name == "combined size" {
				want = ErrCapacityExhausted
			}
			if _, err := svc.Resolve(t.Context(), "a", "guest"); !errors.Is(err, want) || errs.IsTemporary(err) || requests.Load() != 1 {
				t.Fatalf("expected permanent rejection after manifest, got %v, requests=%d", err, requests.Load())
			}
		})
	}
}

func TestArchiveImportWinsDuringRemotePull(t *testing.T) {
	oci.RequireEROFS(t)
	svc := newPullService(t)
	layout, _, local := oci.LayeredLayout(t)
	file := archiveLayout(t, layout)
	remote := oci.MinimalImport(t)
	fixture := &registryFixture{
		t:      t,
		layout: remote.Layout,
	}
	started, resume := make(chan struct{}), make(chan struct{})
	setRegistryTransport(svc, stagingTransport(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/manifests/latest") {
			close(started)
			select {
			case <-resume:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return fixture.RoundTrip(r)
	}), 0)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		got, err := svc.Resolve(ctx, "tenant", "guest")
		if err == nil && got != local {
			err = errors.New("in-flight pull replaced the administrator's tag")
		}
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("pull never started: %v", err)
	}
	info, err := svc.Import(ctx, auth.Principal{
		Root: true,
	}, types.ImageImport{
		Reference: "guest:latest",
		Archive:   file,
		MaxBytes:  4 << 20,
		MaxFiles:  1000,
	})
	close(resume)
	if err != nil || info.Digest != local {
		t.Fatalf("admin import blocked: %+v %v", info, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
