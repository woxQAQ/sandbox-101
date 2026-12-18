package e2e

import (
	"archive/tar"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func compressGuest(t *testing.T, dst io.Writer, write func(io.Writer)) {
	t.Helper()
	enc, err := zstd.NewWriter(dst, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	must(t, err)
	write(enc)
	must(t, enc.Close())
}

func guestArchive(t *testing.T, root, layout string) string {
	t.Helper()
	f, err := os.Create(root + "/guest.tar.zst")
	must(t, err)
	defer f.Close()
	compressGuest(t, f, func(w io.Writer) {
		tw := tar.NewWriter(w)
		must(t, tw.AddFS(os.DirFS(layout)))
		must(t, tw.Close())
	})
	return f.Name()
}

type registryVersion struct {
	manifest imageDescriptor
	index    []byte
}

func blobFile(dir, digest string) string {
	return filepath.Join(dir, strings.TrimPrefix(digest, "sha256:"))
}

// Keep the original uncompressed hashes in rootfs.diff_ids. Only the
// descriptors in the registry manifest refer to the compressed streams.
func registryLayers(t *testing.T, layout, dir string) ([]imageDescriptor, []string) {
	t.Helper()
	var index struct{ Manifests []imageDescriptor }
	must(t, json.Unmarshal(imageRead(t, layout+"/index.json"), &index))
	var manifest struct{ Layers []imageDescriptor }
	src := layout + "/blobs/sha256"
	must(t, json.Unmarshal(imageRead(t, blobFile(src, index.Manifests[0].Digest)), &manifest))
	var ids []string
	var layers []imageDescriptor
	for _, layer := range manifest.Layers {
		ids = append(ids, layer.Digest)
		compressed := imageBlob(t, dir, layerMediaType+"+zstd", func(w io.Writer) {
			f, err := os.Open(blobFile(src, layer.Digest))
			must(t, err)
			defer f.Close()
			compressGuest(t, w, func(dst io.Writer) { _, err := io.Copy(dst, f); must(t, err) })
		})
		layers = append(layers, compressed)
	}
	return layers, ids
}

func registryVersions(t *testing.T, layout, dir string) ([]registryVersion, []imageDescriptor) {
	t.Helper()
	layers, ids := registryLayers(t, layout, dir)
	const media = "application/vnd.oci.image.manifest.v1+json"
	type entry struct {
		imageDescriptor
		Platform    map[string]string `json:"platform"`
		Annotations map[string]string `json:"annotations,omitempty"`
	}
	platform := map[string]string{"os": "linux", "architecture": runtime.GOARCH}
	var versions []registryVersion
	for _, rev := range []string{"first", "second"} {
		config := guestConfig(t, dir, ids, rev)
		manifest := imageBlob(t, dir, media, func(w io.Writer) {
			must(t, json.NewEncoder(w).Encode(map[string]any{"schemaVersion": 2, "mediaType": media, "config": config, "layers": layers}))
		})
		// A matching attestation and a foreign architecture precede the bootable
		// manifest. Neither should be requested. Their bodies are deliberately absent.
		decoy := imageDescriptor{MediaType: media, Digest: "sha256:" + strings.Repeat("a", 64), Size: 100}
		index, err := json.Marshal(map[string]any{
			"schemaVersion": 2, "mediaType": "application/vnd.oci.image.index.v1+json",
			"manifests": []entry{
				{decoy, platform, map[string]string{"vnd.docker.reference.type": "attestation-manifest"}},
				{decoy, map[string]string{"os": "linux", "architecture": "s390x"}, nil},
				{manifest, platform, nil},
			},
		})
		must(t, err)
		versions = append(versions, registryVersion{manifest, index})
	}
	return versions, layers
}
