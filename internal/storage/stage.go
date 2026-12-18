package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/woxQAQ/silo/types"
)

// RemoteDigestResolution binds the selected platform to the verified OCI bytes.
type RemoteDigestResolution struct {
	Digest   string
	Arch     string
	verified *verifiedManifest
}

// StagedImage owns both worker scratch and daemon-sealed publication files.
// Always defer Abort, including after a successful Commit, outside catalog locks.
type StagedImage struct {
	Artifact ImageArtifact

	mu       sync.Mutex
	finished bool
	manager  *HostManager
	scratch  string
	stage    string
	dest     string
	files    []stagedFile
}

// StagedImageImporter is an optional interface implemented by HostManager that
// separates lock-free remote staging and offline unpack from sub-millisecond
// catalog publication, and exposes a lightweight remote manifest digest probe.
type StagedImageImporter interface {
	// ResolveRemoteDigest fetches and verifies only the remote OCI index/manifest
	// and image config to resolve the host-matching single-platform manifest
	// digest and architecture without downloading layer blobs.
	ResolveRemoteDigest(ctx context.Context, req ImportImageRequest) (RemoteDigestResolution, error)

	// StageImage runs optional remote raw-blob staging and offline unpack into
	// private staging directories without holding any catalog lock. The caller
	// must call Abort after use, even if Commit succeeds.
	StageImage(ctx context.Context, req ImportImageRequest) (*StagedImage, error)
}

var _ StagedImageImporter = (*HostManager)(nil)

func (m *HostManager) ImportImage(ctx context.Context, req ImportImageRequest) (image ImageArtifact, err error) {
	s, err := m.StageImage(ctx, req)
	if err != nil {
		return image, err
	}
	defer func() {
		err = errors.Join(err, s.Abort())
	}()
	return s.Commit(ctx)
}

func (m *HostManager) StageImage(ctx context.Context, req ImportImageRequest) (_ *StagedImage, err error) {
	if err := req.Validate(); err != nil {
		return nil, types.NewError(types.ErrCodeInvalidInput, "import.source", "", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scratch, err := m.layout.NewStagingDir("unpack-")
	if err != nil {
		return nil, err
	}
	s := &StagedImage{
		manager: m,
		scratch: scratch,
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Abort())
		}
	}()
	out, err := m.unpackImage(ctx, req, scratch)
	if err != nil {
		return nil, err
	}
	s.Artifact = ImageArtifact{
		Digest:       out.Digest,
		Arch:         out.Arch,
		DefaultGuest: out.DefaultGuest,
	}
	s.dest, err = m.layout.ImageDir(out.Digest)
	if err != nil {
		return nil, err
	}
	s.stage, err = os.MkdirTemp(filepath.Dir(s.dest), ".image-")
	if err != nil {
		return nil, err
	}
	if err := s.prepare(ctx, out.Layers); err != nil {
		return nil, err
	}
	return s, nil
}

func (m *HostManager) unpackImage(ctx context.Context, req ImportImageRequest, scratch string) (UnpackResponse, error) {
	src := unpackSource{
		Kind:           req.Kind,
		SourcePath:     req.SourcePath,
		TargetArch:     m.cfg.HostArch,
		ExpectedDigest: req.ExpectedDigest,
	}
	if req.Kind == ImageSourceRegistry {
		staged, err := m.stageRegistryImage(ctx, req, scratch)
		if err != nil {
			return UnpackResponse{}, err
		}
		src.Kind = ImageSourceLayout
		src.staged = true
		src.SourcePath = staged.LayoutDir
		src.ExpectedDigest = staged.ManifestDigest
		src.PreseededLayers = staged.PreseededLayers
	}
	out, err := m.cfg.Unpack.run(ctx, src, scratch)
	if err != nil {
		return UnpackResponse{}, err
	}
	if out.Arch != m.cfg.HostArch {
		return UnpackResponse{}, types.NewError(types.ErrCodeIncompatible, "import", "incompatible image architecture", nil)
	}
	if src.ExpectedDigest != "" && out.Digest != src.ExpectedDigest {
		return UnpackResponse{}, errors.New("image digest mismatch")
	}
	if len(out.Layers) == 0 || len(out.Layers) > MaxDataLayerDevices {
		return UnpackResponse{}, errors.New("invalid layer count")
	}
	if err := out.DefaultGuest.Validate(); err != nil {
		return UnpackResponse{}, err
	}
	return out, nil
}

// Commit publishes once. Cleanup is intentionally left to Abort.
func (s *StagedImage) Commit(ctx context.Context) (ImageArtifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished || s.manager == nil {
		return ImageArtifact{}, errors.New("image stage is closed")
	}
	s.finished = true
	s.manager.images.Lock()
	defer s.manager.images.Unlock()
	if err := s.publish(ctx); err != nil {
		return ImageArtifact{}, err
	}
	return s.Artifact, nil
}

// Abort releases only private paths. Published inodes belong to the catalog.
func (s *StagedImage) Abort() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finished = true
	if len(s.files) != 0 {
		m := s.manager
		m.pendingMu.Lock()
		for _, f := range s.files {
			f.pending.users--
			if f.pending.users == 0 {
				delete(m.pending, f.content)
			}
		}
		m.pendingMu.Unlock()
		s.files = nil
	}
	var err error
	for _, path := range []*string{&s.stage, &s.scratch} {
		if *path == "" {
			continue
		}
		if e := removeTree(*path); e != nil {
			err = errors.Join(err, e)
		} else {
			*path = ""
		}
	}
	return err
}
