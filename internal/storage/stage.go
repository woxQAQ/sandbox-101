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
// Always defer Close, including after a successful Commit, outside catalog locks.
type StagedImage interface {
	Artifact() ImageArtifact
	Commit(ctx context.Context) error
	Close() error
}

type stagedImage struct {
	artifact ImageArtifact

	mu       sync.Mutex
	finished bool
	manager  *HostManager
	scratch  string
	stage    string
	dest     string
	files    []stagedFile
}

func (m *HostManager) StageImage(ctx context.Context, req ImportImageRequest) (_ StagedImage, err error) {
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
	s := &stagedImage{
		manager: m,
		scratch: scratch,
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Close())
		}
	}()
	out, err := m.unpackImage(ctx, req, scratch)
	if err != nil {
		return nil, err
	}
	s.artifact = ImageArtifact{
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

func (s *stagedImage) Artifact() ImageArtifact {
	return s.artifact
}

// Commit publishes once. Cleanup is intentionally left to Close.
func (s *stagedImage) Commit(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished || s.manager == nil {
		return errors.New("image stage is closed")
	}
	s.finished = true
	s.manager.images.Lock()
	defer s.manager.images.Unlock()
	return s.publish(ctx)
}

// Close releases only private paths. Published inodes belong to the catalog.
func (s *stagedImage) Close() error {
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
