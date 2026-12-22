package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/woxQAQ/silo/types"
)

type snapshotStage struct {
	mu               sync.Mutex
	manager          *HostManager
	sourceInstanceID string
	dir              string
	closed           bool
}

type snapshotFile struct {
	name   string
	digest *SnapshotFileDigest
}

// Manifest paths are assertions. Only the fixed names below may be opened.
func (s *SnapshotManifest) files() []snapshotFile {
	return []snapshotFile{
		{"config.json", &s.Config},
		{"state.json", &s.DeviceState},
		{"memory-ranges", &s.Memory},
		{"writable.ext4", &s.WritableDisk},
	}
}

func (m *HostManager) BeginSnapshot(ctx context.Context, sourceInstanceID string) (SnapshotStage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := m.layout.InstanceWritablePath(sourceInstanceID); err != nil {
		return nil, err
	}
	dir, err := m.layout.NewStagingDir("snapshot-")
	if err != nil {
		return nil, err
	}
	return &snapshotStage{
		manager:          m,
		sourceInstanceID: sourceInstanceID,
		dir:              dir,
	}, nil
}

func (s *snapshotStage) Dir() string {
	return s.dir
}

func (s *snapshotStage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.dir == "" {
		return nil
	}
	if err := removeTree(s.dir); err != nil {
		return err
	}
	s.dir = ""
	return nil
}

// Seal builds a private copy so open descriptors in the VMM cannot modify the
// published files, even after the source instance resumes.
func (s *snapshotStage) Seal(ctx context.Context, req SealSnapshotRequest) (SnapshotArtifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.dir == "" || s.manager == nil {
		return SnapshotArtifact{}, errors.New("snapshot stage is closed")
	}
	if err := req.Validate(); err != nil {
		return SnapshotArtifact{}, err
	}
	if err := ctx.Err(); err != nil {
		return SnapshotArtifact{}, err
	}
	m := s.manager
	if req.HostCompatFingerprint != m.cfg.CompatFingerprint {
		return SnapshotArtifact{}, types.NewError(types.ErrCodeIncompatible, "storage.seal", "", nil)
	}
	dest, err := m.layout.SnapshotDir(req.SnapshotID)
	if err != nil {
		return SnapshotArtifact{}, err
	}
	sources, err := s.sources(req)
	if err != nil {
		return SnapshotArtifact{}, err
	}
	// Moving a directory across parents requires write access to update '..'.
	// A hidden sibling can be published with mode 0500 already in force.
	dir, err := os.MkdirTemp(filepath.Dir(dest), ".snapshot-")
	if err != nil {
		return SnapshotArtifact{}, err
	}
	manifest := SnapshotManifest{
		FormatVersion:     SnapshotFormatVersion,
		SnapshotID:        req.SnapshotID,
		ImageDigest:       req.ImageDigest,
		Arch:              m.cfg.HostArch,
		CompatFingerprint: req.HostCompatFingerprint,
		Shape:             req.Shape,
	}
	if err := manifest.stage(ctx, dir, sources); err != nil {
		return SnapshotArtifact{}, errors.Join(err, removeTree(dir))
	}
	if err := publish(dir, dest); err != nil {
		return SnapshotArtifact{}, errors.Join(err, removeTree(dir))
	}
	return manifest.artifact(relative(m.layout.DataDir, dest)), nil
}

func (s *snapshotStage) sources(req SealSnapshotRequest) (map[string]string, error) {
	m := s.manager
	sources := map[string]string{
		"config.json":   req.ConfigFile,
		"state.json":    req.StateFile,
		"memory-ranges": req.MemoryFile,
	}
	for name, input := range sources {
		path := filepath.Join(s.dir, name)
		if input != name && input != path {
			return nil, fmt.Errorf("invalid staged snapshot path for %s", name)
		}
		source, err := m.layout.ResolveSafe(relative(m.layout.DataDir, path))
		if err != nil {
			return nil, err
		}
		sources[name] = source
	}
	disk, err := m.layout.InstanceWritablePath(s.sourceInstanceID)
	if err != nil {
		return nil, err
	}
	sources["writable.ext4"] = disk
	return sources, nil
}

func (s *SnapshotManifest) stage(ctx context.Context, dir string, sources map[string]string) error {
	for _, file := range s.files() {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := filepath.Join(dir, file.name)
		if _, err := cloneFile(ctx, sources[file.name], path); err != nil {
			return err
		}
		size, err := sealRegular(path)
		if err != nil {
			return err
		}
		hash, err := fileHash(ctx, path)
		if err != nil {
			return err
		}
		*file.digest = SnapshotFileDigest{
			RelPath:   file.name,
			SizeBytes: size,
			SHA256:    hash,
		}
	}
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return err
	}
	if _, err := sealRegular(path); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		return err
	}
	return ctx.Err()
}

func (s SnapshotManifest) artifact(dir string) SnapshotArtifact {
	var size uint64
	for _, file := range s.files() {
		size += file.digest.SizeBytes
	}
	return SnapshotArtifact{
		SnapshotID:        s.SnapshotID,
		CompatFingerprint: s.CompatFingerprint,
		SizeBytes:         size,
		Manifest:          s,
		Meta: SnapshotStorageMeta{
			Dir:          dir,
			ManifestPath: filepath.Join(dir, "manifest.json"),
			ConfigPath:   filepath.Join(dir, s.Config.RelPath),
			StatePath:    filepath.Join(dir, s.DeviceState.RelPath),
			MemoryPath:   filepath.Join(dir, s.Memory.RelPath),
			WritablePath: filepath.Join(dir, s.WritableDisk.RelPath),
		},
	}
}

// ResolveSnapshotRestore resolves and verifies the host restore directory for
// snapshotID against persisted metadata.
func (m *HostManager) ResolveSnapshotRestore(ctx context.Context, snapshotID string, meta SnapshotStorageMeta) (SnapshotRestoreFiles, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotRestoreFiles{}, err
	}
	dir, err := m.layout.ResolveSafe(meta.Dir)
	if err != nil {
		return SnapshotRestoreFiles{}, err
	}
	disk, err := m.layout.ResolveSafe(meta.WritablePath)
	if err != nil {
		return SnapshotRestoreFiles{}, err
	}
	expected, err := m.layout.SnapshotDir(snapshotID)
	if err != nil {
		return SnapshotRestoreFiles{}, err
	}
	if expected != dir || filepath.Dir(disk) != dir {
		return SnapshotRestoreFiles{}, errors.New("snapshot paths do not match reservation")
	}
	return SnapshotRestoreFiles{
		RestoreDir: dir,
	}, nil
}

// VerifySnapshotCompat checks all payloads before allowing restore.
func (m *HostManager) VerifySnapshotCompat(ctx context.Context, req VerifySnapshotRequest) (SnapshotManifest, error) {
	if err := req.Validate(); err != nil {
		return SnapshotManifest{}, err
	}
	if err := ctx.Err(); err != nil {
		return SnapshotManifest{}, err
	}
	var manifest SnapshotManifest
	if err := m.verifySnapshot(ctx, req, &manifest); err != nil {
		if ctx.Err() != nil {
			return SnapshotManifest{}, ctx.Err()
		}
		return SnapshotManifest{}, types.NewError(types.ErrCodeIncompatible, "storage.verify", "", err)
	}
	return manifest, nil
}

func (m *HostManager) verifySnapshot(ctx context.Context, req VerifySnapshotRequest, s *SnapshotManifest) error {
	dir, err := m.layout.SnapshotDir(req.SnapshotID)
	if err != nil {
		return err
	}
	if err := s.load(dir); err != nil {
		return err
	}
	if !s.matches(req, m.cfg) {
		return errors.New("snapshot compatibility mismatch")
	}
	return s.verifyFiles(ctx, dir)
}

func (s SnapshotManifest) matches(req VerifySnapshotRequest, cfg Config) bool {
	return s.FormatVersion == SnapshotFormatVersion && s.SnapshotID == req.SnapshotID &&
		s.ImageDigest == req.ExpectedImageDigest && s.Shape == req.ExpectedShape &&
		s.Arch == req.ExpectedArch && s.Arch == cfg.HostArch &&
		s.CompatFingerprint == req.ExpectedCompatFingerprint && s.CompatFingerprint == cfg.CompatFingerprint
}

func (s *SnapshotManifest) load(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode() != os.ModeDir|0o500 {
		return errors.New("invalid snapshot directory mode")
	}
	f, err := regular(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	info, err = f.Stat()
	if err != nil {
		return err
	}
	if info.Mode() != 0o400 || info.Size() > metadataLimit {
		return errors.New("invalid manifest mode")
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, s)
}

func (s *SnapshotManifest) verifyFiles(ctx context.Context, dir string) error {
	for _, file := range s.files() {
		d := file.digest
		if d.RelPath != file.name || d.SizeBytes == 0 || !digestOK(d.SHA256) {
			return fmt.Errorf("invalid snapshot descriptor for %s", file.name)
		}
		path := filepath.Join(dir, file.name)
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if info.Mode() != 0o400 || uint64(info.Size()) != d.SizeBytes {
			return fmt.Errorf("snapshot mode or size mismatch for %s", file.name)
		}
		hash, err := fileHash(ctx, path)
		if err != nil {
			return err
		}
		if hash != d.SHA256 {
			return fmt.Errorf("snapshot digest mismatch for %s", file.name)
		}
	}
	return ctx.Err()
}
