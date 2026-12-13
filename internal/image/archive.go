package image

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path"
	"strings"

	"github.com/distribution/reference"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/erofs"
)

func validArchiveEntry(h *tar.Header, name string) bool {
	if h.Typeflag != tar.TypeReg || len(name) > 4096 || path.IsAbs(name) {
		return false
	}
	return name != "." && name != ".." && !strings.HasPrefix(name, "../")
}

func (s *imageStage) archive(ctx context.Context, file string, ref reference.Named, limit int64) (string, error) {
	f, err := fsutil.OpenRegularNonBlock(file)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = f.Close()
	}()
	input := bufio.NewReader(checkedReader{ctx, f})
	var stream io.Reader = input
	if magic, _ := input.Peek(2); bytes.Equal(magic, []byte{0x1f, 0x8b}) {
		gz, err := gzip.NewReader(input)
		if err != nil {
			return "", err
		}
		defer func() {
			_ = gz.Close()
		}()
		stream = gz
	}
	// Include headers, padding and gzip trailers in the decompression bound.
	bounded := &io.LimitedReader{
		R: stream,
		N: limit + 32<<20,
	}
	tr := tar.NewReader(bounded)
	files := make(map[string]v1.Descriptor)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
		if h.Typeflag == tar.TypeDir {
			continue
		}
		name := path.Clean(h.Name)
		_, duplicate := files[name]
		if duplicate || len(files) >= 65536 || !validArchiveEntry(h, name) {
			return "", errors.New("invalid image archive entry")
		}
		desc, err := s.put(ctx, tr, h.Size)
		if err != nil {
			return "", err
		}
		files[name] = desc
	}
	if _, err := io.Copy(io.Discard, bounded); err != nil {
		return "", err
	}
	if bounded.N == 0 {
		return "", errors.New("image archive exceeds decompression limit")
	}
	if index, ok := files["index.json"]; ok {
		for range 4 {
			desc, err := s.selectImage(index, ref)
			if err != nil {
				return "", err
			}
			if !isIndex(desc.MediaType) {
				var manifest v1.Manifest
				if err := s.metadata(desc, &manifest); err != nil {
					return "", err
				}
				if err := s.validateArchive(manifest); err != nil {
					return "", err
				}
				return desc.Digest.String(), nil
			}
			index = desc
		}
		return "", errors.New("image index nesting limit exceeded")
	}
	return s.dockerManifest(ctx, files, ref)
}

func (s *imageStage) validateArchive(manifest v1.Manifest) error {
	if err := erofs.ValidateImageManifest(manifest, maxStagingBytes); err != nil {
		return err
	}
	var config v1.Image
	if err := s.metadata(manifest.Config, &config); err != nil {
		return err
	}
	if err := erofs.ValidateImageConfig(manifest, config); err != nil {
		return err
	}
	for _, layer := range manifest.Layers {
		if !s.contains(layer) {
			return errors.New("missing archived layer or size mismatch")
		}
	}
	return nil
}

// Legacy docker save archives contain a config and ordered layers but no
// registry manifest. Derive a stable OCI manifest using the exact layer bytes.
func (s *imageStage) dockerManifest(ctx context.Context, files map[string]v1.Descriptor, ref reference.Named) (string, error) {
	var entries []struct {
		Config   string
		RepoTags []string
		Layers   []string
	}
	if err := s.metadata(files["manifest.json"], &entries); err != nil {
		return "", err
	}
	selected := -1
	for i, item := range entries {
		for _, tag := range item.RepoTags {
			if candidate, err := reference.ParseDockerRef(tag); err == nil && candidate.String() == ref.String() {
				if selected >= 0 && selected != i {
					return "", errors.New("multiple archived images match the requested tag")
				}
				selected = i
			}
		}
	}
	if len(entries) == 1 {
		selected = 0
	}
	if selected < 0 {
		return "", errors.New("archive requires one image or a matching tag")
	}
	entry := entries[selected]
	manifest := v1.Manifest{
		MediaType: v1.MediaTypeImageManifest,
		Config:    files[path.Clean(entry.Config)],
	}
	manifest.SchemaVersion = 2
	manifest.Config.MediaType = v1.MediaTypeImageConfig
	if manifest.Config.Size == 0 || len(entry.Layers) > erofs.MaxImageDataDevices {
		return "", errors.New("invalid docker archive manifest")
	}
	for _, name := range entry.Layers {
		desc, ok := files[path.Clean(name)]
		if !ok || desc.Size < 2 {
			return "", errors.New("missing or truncated docker layer")
		}
		desc.MediaType = v1.MediaTypeImageLayer
		if s.entries[desc.Digest].magic == [2]byte{0x1f, 0x8b} {
			desc.MediaType = v1.MediaTypeImageLayerGzip
		}
		manifest.Layers = append(manifest.Layers, desc)
	}
	if err := s.validateArchive(manifest); err != nil {
		return "", err
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return "", err
	}
	desc, err := s.put(ctx, bytes.NewReader(raw), int64(len(raw)))
	return desc.Digest.String(), err
}
