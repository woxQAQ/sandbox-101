package component_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/test/oci"
	"github.com/woxQAQ/silo/types"
)

func TestArchiveImportByReferenceAcrossRestart(t *testing.T) {
	oci.RequireEROFS(t)
	cp := harness.OpenControlPlane(t, nil)
	layout, _, digest := oci.LayeredLayout(t)
	var raw bytes.Buffer
	tw := tar.NewWriter(&raw)
	if err := tw.AddFS(os.DirFS(layout)); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "guest.tar")
	if err := os.WriteFile(file, raw.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	importImage := func(name, archive string) (types.ImageInfo, error) {
		return cp.App.Images.Import(t.Context(), cp.Root, types.ImageImport{
			Reference: name,
			Archive:   archive,
			MaxBytes:  4 << 20,
			MaxFiles:  1000,
		})
	}
	if _, err := importImage("guest", layout); err == nil {
		t.Fatal("accepted directory as archive")
	}
	if info, err := importImage("guest", file); err != nil || info.Digest != digest {
		t.Fatalf("import OCI archive: %+v %v", info, err)
	}

	blob := func(d string) []byte {
		data, err := os.ReadFile(filepath.Join(layout, "blobs", "sha256", strings.TrimPrefix(d, "sha256:")))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	var manifest v1.Manifest
	if err := json.Unmarshal(blob(digest), &manifest); err != nil {
		t.Fatal(err)
	}
	raw.Reset()
	gz := gzip.NewWriter(&raw)
	tw = tar.NewWriter(gz)
	put := func(name string, data []byte) {
		if err := tw.WriteHeader(&tar.Header{
			Name: name,
			Size: int64(len(data)),
			Mode: 0o600,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	put("config.json", blob(manifest.Config.Digest.String()))
	var layers []string
	for i, layer := range manifest.Layers {
		name := fmt.Sprintf("%d/layer.tar", i)
		put(name, blob(layer.Digest.String()))
		layers = append(layers, name)
	}
	data, err := json.Marshal([]map[string]any{
		{
			"Config": "config.json",
			"Layers": layers,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	put("manifest.json", data)
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, raw.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	saved, err := importImage("local/guest:v1", file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(file, int64(raw.Len()-4)); err != nil {
		t.Fatal(err)
	}
	if _, err := importImage("guest", file); err == nil {
		t.Fatal("truncated gzip replaced existing tag")
	}
	cp.Reopen(t, nil)
	template, err := cp.App.Sandbox.CreateTemplate(t.Context(), cp.Tenant, "named-template", types.CreateTemplateRequest{
		Image: "guest:latest",
		Shape: harness.DefaultShape,
	})
	if err != nil || template.Image != digest {
		t.Fatalf("build from imported reference: %+v %v", template, err)
	}
	for name, want := range map[string]string{
		"docker.io/library/guest:latest": digest,
		"local/guest:v1":                 saved.Digest,
	} {
		body := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"policy":{"mode":"none"}}`, name)
		var delivery types.SandboxDelivery
		if err := json.Unmarshal(postClaim(t, cp.HTTPHandler(), claimCall{
			body:   body,
			status: http.StatusCreated,
		}), &delivery); err != nil {
			t.Fatal(err)
		}
		if delivery.Sandbox.Image != want {
			t.Fatalf("%s resolved to %s, want %s", name, delivery.Sandbox.Image, want)
		}
	}
}
