package image

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"

	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/storage"
)

const (
	metadataLimit   = 16 << 20
	maxStagingBytes = 16 << 30
	stagingDir      = "image-staging"
)

// SafeRemoveTree checks mounts at and below its target. Also reject a mount
// or symlink at the shared parent before creating or enumerating operations.
func (s *Service) openStaging(create bool) (*os.File, error) {
	data, err := fsutil.OpenDir(s.directory)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = data.Close()
	}()
	return fsutil.OpenConfinedDir(data, stagingDir, create, 0o700)
}

func (s *Service) createStage() (string, error) {
	parent, err := s.openStaging(true)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = parent.Close()
	}()
	id := newWorkID()
	if err := fsutil.MkdirAt(parent, id, 0o700); err != nil {
		return "", err
	}
	return filepath.Join(parent.Name(), id), nil
}

func (s *Service) removeStage(ctx context.Context, path string) {
	if err := storage.SafeRemoveTree(context.WithoutCancel(ctx), s.directory, path); err != nil {
		slog.Warn("silo retained image staging entry", "path", path, errs.LogAttr(err))
	}
}

func (s *Service) reconcileStaging(ctx context.Context) {
	parent, err := s.openStaging(false)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		slog.Warn("silo could not open image staging directory", errs.LogAttr(err))
		return
	}
	defer func() {
		_ = parent.Close()
	}()
	names, err := parent.Readdirnames(-1)
	if err != nil {
		slog.Warn("silo could not enumerate image staging directory", errs.LogAttr(err))
	}
	for _, name := range names {
		s.removeStage(ctx, filepath.Join(parent.Name(), name))
	}
}

// imageStage writes only content-addressed regular files. Neither archive
// paths nor registry-provided URLs become local paths.
type imageStage struct {
	root    string
	entries map[digest.Digest]blobEntry
	quota   stageQuota
}

// Descriptors supplied by an archive must match the bytes staged by put.
type blobEntry struct {
	size  int64
	magic [2]byte
}

func (s *imageStage) contains(desc v1.Descriptor) bool {
	entry, ok := s.entries[desc.Digest]
	return ok && entry.size == desc.Size
}

func (s *imageStage) blobs() string {
	return filepath.Join(s.root, "blobs", "sha256")
}

type checkedReader struct {
	ctx context.Context
	r   io.Reader
}

func (r checkedReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func (s *imageStage) put(ctx context.Context, r io.Reader, size int64) (v1.Descriptor, error) {
	var desc v1.Descriptor
	if size < 0 {
		return desc, errors.New("negative image blob size")
	}
	if size > maxStagingBytes-s.quota.charged {
		return desc, errs.Fail(ErrCapacityExhausted, "image.staging.blob")
	}
	entry := blobEntry{
		size: size,
	}
	input := io.LimitReader(checkedReader{ctx, r}, size+1)
	prefix := entry.magic[:min(2, size)]
	if _, err := io.ReadFull(input, prefix); err != nil {
		return desc, err
	}
	f, err := os.CreateTemp(s.root, "blob-")
	if err != nil {
		return desc, err
	}
	d := digest.SHA256.Digester()
	out := bufio.NewWriterSize(stageWriter{ctx, &s.quota, io.MultiWriter(f, d.Hash())}, int(min(size, 1<<20)))
	n, err := io.Copy(out, io.MultiReader(bytes.NewReader(prefix), input))
	if err == nil && n == size {
		err = out.Flush()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return desc, err
	}
	if n != size {
		return desc, errors.New("image blob size mismatch")
	}
	desc.Size, desc.Digest = n, d.Digest()
	if err := os.Rename(f.Name(), filepath.Join(s.blobs(), desc.Digest.Encoded())); err != nil {
		return desc, err
	}
	s.entries[desc.Digest] = entry
	return desc, nil
}

func (s *imageStage) metadata(desc v1.Descriptor, dst any) error {
	if desc.Size <= 0 || desc.Size > metadataLimit {
		return errors.New("invalid image metadata size")
	}
	if !s.contains(desc) {
		return errors.New("missing image metadata or size mismatch")
	}
	path := filepath.Join(s.blobs(), desc.Digest.Encoded())
	if err := fsutil.Regular(path); err != nil {
		return err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if digest.FromBytes(data) != desc.Digest {
		return errors.New("staged image metadata changed")
	}
	return json.Unmarshal(data, dst)
}

func isIndex(media string) bool {
	return media == v1.MediaTypeImageIndex || media == "application/vnd.docker.distribution.manifest.list.v2+json"
}

// Select the host image, ignoring attestations and other architectures.
func (s *imageStage) selectImage(index v1.Descriptor, ref reference.Named) (v1.Descriptor, error) {
	var doc v1.Index
	if err := s.metadata(index, &doc); err != nil {
		return v1.Descriptor{}, err
	}
	var selected, matches []v1.Descriptor
	for _, d := range doc.Manifests {
		if d.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
			continue
		}
		if p := d.Platform; p != nil && (p.OS != "linux" || p.Architecture != runtime.GOARCH) {
			continue
		}
		if tag, ok := ref.(reference.Tagged); ok {
			name := d.Annotations[v1.AnnotationRefName]
			if name == tag.Tag() || name == ref.String() || name == reference.FamiliarString(ref) {
				matches = append(matches, d)
			}
		}
		selected = append(selected, d)
	}
	if len(matches) > 0 {
		selected = matches
	}
	if len(selected) != 1 {
		return v1.Descriptor{}, fmt.Errorf("expected one linux/%s image, found %d", runtime.GOARCH, len(selected))
	}
	return selected[0], nil
}
