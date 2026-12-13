package image

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/test/oci"
	"github.com/woxQAQ/silo/types"
)

func archiveLayout(t *testing.T, layout string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "guest.tar")
	f, err := os.Create(file)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(f)
	if err := errors.Join(tw.AddFS(os.DirFS(layout)), tw.Close(), f.Close()); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestArchiveSelectionSkipsPlatformlessAttestations(t *testing.T) {
	oci.RequireEROFS(t)
	layout, layers, want := oci.LayeredLayout(t)
	indexFile := filepath.Join(layout, "index.json")
	data, err := os.ReadFile(indexFile)
	if err != nil {
		t.Fatal(err)
	}
	var index v1.Index
	if err := json.Unmarshal(data, &index); err != nil {
		t.Fatal(err)
	}
	attestation := v1.Descriptor{
		MediaType: v1.MediaTypeImageManifest,
		Annotations: map[string]string{
			"vnd.docker.reference.type": "attestation-manifest",
			v1.AnnotationRefName:        "demo",
		},
	}
	index.Manifests = append(index.Manifests, attestation)
	data, err = json.Marshal(index)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(indexFile, data, 0o600); err != nil {
		t.Fatal(err)
	}
	svc := newPullService(t)
	req := types.ImageImport{
		Reference: "guest:demo",
		Archive:   archiveLayout(t, layout),
		MaxBytes:  4 << 20,
		MaxFiles:  1000,
	}
	info, err := svc.Import(t.Context(), auth.Principal{
		Root: true,
	}, req)
	if err != nil || info.Digest != want {
		t.Fatalf("expected platform image %s, got %s, %v", want, info.Digest, err)
	}

	// A catalog hit must not let a corrupted archive bind another tag.
	layer := layers[0].Descriptor
	if err := os.WriteFile(filepath.Join(layout, "blobs", "sha256", layer.Digest.Encoded()), make([]byte, layer.Size), 0o600); err != nil {
		t.Fatal(err)
	}
	req.Reference, req.Archive = "guest:corrupt", archiveLayout(t, layout)
	if _, err := svc.Import(t.Context(), auth.Principal{
		Root: true,
	}, req); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("corrupted layer with original path and size: %v", err)
	}
}

func TestArchiveBudgetChecksScaleWithBytes(t *testing.T) {
	file := filepath.Join(t.TempDir(), "entries.tar")
	f, err := os.Create(file)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(f)
	for i := range 64 {
		name := strconv.Itoa(i) + ".data"
		if err := tw.WriteHeader(&tar.Header{
			Name: name,
			Size: 1,
			Mode: 0o600,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(tw.Close(), f.Close()); err != nil {
		t.Fatal(err)
	}
	svc := newPullService(t)
	var checks atomic.Int64
	svc.hostDiskUsage = func(context.Context, store.DBTX) (int64, error) {
		checks.Add(1)
		return 0, nil
	}
	// The archive is deliberately missing its manifest. Count staging only.
	_, err = svc.Import(t.Context(), auth.Principal{
		Root: true,
	}, types.ImageImport{
		Reference: "guest",
		Archive:   file,
	})
	if !errors.Is(err, ErrIncompatible) {
		t.Fatalf("expected missing manifest error: %v", err)
	}
	t.Logf("host disk usage queries for 64 small entries: %d", checks.Load())
	if checks.Load() == 0 || checks.Load() > 3 {
		t.Fatalf("unexpected staging query count: %d", checks.Load())
	}
}
