package storage

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/klauspost/compress/zstd"

	"github.com/woxQAQ/silo/types"
)

func zstdFrame(t *testing.T, data []byte, oversized bool) []byte {
	t.Helper()
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithSingleSegment(false))
	checkImport(t, err)
	frame := encoder.EncodeAll(data, nil)
	checkImport(t, encoder.Close())
	if oversized {
		// Only raise the window descriptor to 256 MiB. The payload, declared
		// output size and checksum remain valid and well below the byte limits.
		if frame[4]&0x20 != 0 {
			t.Fatal("expected explicit zstd window")
		}
		frame[5] = 18 << 3
	}
	return frame
}

func zstdImage(t *testing.T, media string, oversized bool) ociFixture {
	t.Helper()
	f := newOCIImage(t, nil)
	dir := f.layout.SourcePath
	files, m := registryFixture(t, f)
	data := zstdFrame(t, files["blobs/"+m.Layers[0].Digest], oversized)
	layer := importBlob(t, dir, media, data)
	m.Layers[0] = descriptor{
		Digest:    layer.Digest,
		MediaType: media,
		Size:      int64(layer.Size),
	}
	leaf := importBlob(t, dir, MediaTypeOCIManifest, importJSON(t, m))
	f.layout.ExpectedDigest = leaf.Digest
	index := ociIndex{
		SchemaVersion: 2,
		MediaType:     MediaTypeOCIIndex,
		Manifests: []descriptor{
			{
				MediaType: MediaTypeOCIManifest,
				Digest:    importDigest(nil),
				Size:      1,
				Platform: &ociPlatform{
					OS:           "linux",
					Architecture: "other",
				},
			},
			{
				MediaType: leaf.MediaType,
				Digest:    leaf.Digest,
				Size:      int64(leaf.Size),
				Platform: &ociPlatform{
					OS:           "linux",
					Architecture: runtime.GOARCH,
				},
			},
		},
	}
	sub := importBlob(t, dir, MediaTypeOCIIndex, importJSON(t, index))
	index.Manifests = []descriptor{
		{
			MediaType: sub.MediaType,
			Digest:    sub.Digest,
			Size:      int64(sub.Size),
		},
	}
	checkImport(t, os.WriteFile(filepath.Join(dir, "index.json"), importJSON(t, index), 0o600))
	return f
}

func zstdArchive(t *testing.T, f ociFixture, oversized bool) ImportImageRequest {
	t.Helper()
	req := f.archive(t, nil)
	data, err := os.ReadFile(req.SourcePath)
	checkImport(t, err)
	req.SourcePath += ".zst"
	checkImport(t, os.WriteFile(req.SourcePath, zstdFrame(t, data, oversized), 0o600))
	return req
}

func TestOfflineZstdAndPlatformSelection(t *testing.T) {
	for _, media := range []string{mediaTypeOCILayerTarZstd, mediaTypeDockerLayerTarZstd} {
		f := zstdImage(t, media, false)
		manager, err := NewHostManager(Config{
			DataDir: importTempDir(t),
		})
		checkImport(t, err)
		for _, req := range []ImportImageRequest{f.layout, zstdArchive(t, f, false)} {
			req.ExpectedDigest = ""
			image, err := stageAndCommitImage(t.Context(), manager, req)
			checkImport(t, err)
			if image.Digest != f.layout.ExpectedDigest {
				t.Fatal("selected the wrong platform manifest")
			}
			root := f.openRoot(t, os.DirFS(manager.layout.DataDir), image.Meta)
			checkImportFile(t, root, "app/base", baseContents)
		}
		checkImport(t, manager.RemoveImage(t.Context(), f.layout.ExpectedDigest, f.diffIDs))
	}
}

func TestOfflineZstdWindowLimit(t *testing.T) {
	valid := zstdImage(t, mediaTypeOCILayerTarZstd, false)
	checkImportRejected(t, zstdArchive(t, valid, true), UnpackConfig{})
	checkImportRejected(t, zstdImage(t, mediaTypeOCILayerTarZstd, true).layout, UnpackConfig{})
	checkImportRejected(t, valid.layout, UnpackConfig{
		MaxZstdWindowBytes: 1024,
	})
}

func TestOfflineIndexBoundAndIncompatiblePlatform(t *testing.T) {
	f := zstdImage(t, mediaTypeOCILayerTarZstd, false)
	requireRegistryError(t, Config{
		DataDir:  importTempDir(t),
		HostArch: "unavailable",
	}, f.layout, types.ErrCodeIncompatible)
	dir := f.layout.SourcePath
	path := filepath.Join(dir, "index.json")
	for range 2 {
		data, err := os.ReadFile(path)
		checkImport(t, err)
		d := importBlob(t, dir, MediaTypeOCIIndex, data)
		checkImport(t, os.WriteFile(path, importJSON(t, ociIndex{
			SchemaVersion: 2,
			Manifests: []descriptor{
				{
					MediaType: d.MediaType,
					Digest:    d.Digest,
					Size:      int64(d.Size),
				},
			},
		}), 0o600))
	}
	requireRegistryError(t, Config{
		DataDir: importTempDir(t),
	}, f.layout, types.ErrCodeInvalidInput)
}
