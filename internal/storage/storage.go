// Package storage manages unprivileged OCI unpack, content-addressed EROFS
// layers, atomic full-machine Snapshot sealing and compatibility verification,
// reflink COW writable volumes, and confined physical cleanup without holding
// persistent state.
package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

// Manager defines Silo's stateless host storage boundary invoked by internal/core.
type Manager interface {
	// ResolveRemoteDigest fetches and verifies only the remote OCI index/manifest
	// and image config to resolve the host-matching single-platform manifest
	// digest and architecture without downloading layer blobs.
	ResolveRemoteDigest(ctx context.Context, req ImportImageRequest) (RemoteDigestResolution, error)

	// StageImage runs optional remote raw-blob staging and offline unpack into
	// private staging directories without holding any catalog lock. The caller
	// must call Close after use, even if Commit succeeds.
	StageImage(ctx context.Context, req ImportImageRequest) (StagedImage, error)

	// PrepareWritableVolume provisions a fresh ext4 writable image sized to
	// diskMiB for a cold-boot or Standby Cache Instance.
	PrepareWritableVolume(ctx context.Context, instanceID string, diskMiB uint32) (WritableVolume, error)

	// CloneInstanceVolume creates a one-way COW writable disk and private
	// backing directory for targetInstanceID from a quiesced parent instance's
	// writable disk, attempting FICLONE reflink first and falling back to
	// sparse-aware copy when reflinks are unsupported.
	CloneInstanceVolume(ctx context.Context, targetInstanceID, sourceInstanceID string) (WritableVolume, error)

	// CloneSnapshotVolume creates a one-way COW writable disk for
	// targetInstanceID from a sealed Snapshot's immutable writable disk.
	CloneSnapshotVolume(ctx context.Context, targetInstanceID, snapshotID string) (WritableVolume, error)

	// BeginSnapshot allocates a private staging directory bound to
	// sourceInstanceID so the caller can export VMM state files and atomically
	// seal them alongside a COW clone of that instance's writable disk.
	// Callers must always call Close on the returned SnapshotStage.
	BeginSnapshot(ctx context.Context, sourceInstanceID string) (SnapshotStage, error)

	// VerifySnapshotCompat verifies a Snapshot's compatibility fingerprint,
	// architecture, image digest, shape, and file SHA-256 digests,
	// returning types.ErrCodeIncompatible on mismatch.
	VerifySnapshotCompat(ctx context.Context, req VerifySnapshotRequest) (SnapshotManifest, error)

	// ResolveImageBoot resolves and verifies the host paths of an image's
	// kernel, initramfs, root EROFS, and data layer files from persisted metadata.
	ResolveImageBoot(ctx context.Context, meta ImageStorageMeta) (ImageBootFiles, error)

	// ResolveSnapshotRestore resolves and verifies the host restore directory
	// for snapshotID against persisted metadata.
	ResolveSnapshotRestore(ctx context.Context, snapshotID string, meta SnapshotStorageMeta) (SnapshotRestoreFiles, error)

	// RemoveImage idempotently deletes images/<digest>/ and any unreferenced
	// content-addressed EROFS layers explicitly supplied by core.
	RemoveImage(ctx context.Context, digest string, unusedDiffIDs []string) error

	// RemoveSnapshot idempotently deletes snapshots/<snapshotID>/.
	RemoveSnapshot(ctx context.Context, snapshotID string) error

	// RemoveInstanceVolume idempotently deletes instances/<instanceID>/.
	RemoveInstanceVolume(ctx context.Context, instanceID string) error

	// CleanStaging sweeps scratch space and hidden publication directories
	// during daemon startup reconciliation.
	CleanStaging(ctx context.Context) error
}

// HostManager is the local Linux filesystem implementation of Manager.
type HostManager struct {
	layout Layout
	cfg    Config
	images sync.Mutex

	// Overlapping imports can publish identical files between staging and commit.
	pendingMu sync.Mutex
	pending   map[fileContent]*publication
}

var _ Manager = (*HostManager)(nil)

func NewHostManager(cfg Config) (*HostManager, error) {
	l, err := NewLayout(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	if cfg.HostArch == "" {
		cfg.HostArch = runtime.GOARCH
	}
	if cfg.MkfsExt4Binary == "" {
		cfg.MkfsExt4Binary = "mkfs.ext4"
	}
	if err := cfg.Unpack.defaults(); err != nil {
		return nil, err
	}
	reg, err := cfg.Registry.Resolve()
	if err != nil {
		return nil, err
	}
	cfg.Registry = reg
	for _, dir := range []string{"images", "layers", "instances", "staging", "snapshots"} {
		p, err := l.ResolveSafe(dir)
		if err != nil {
			return nil, err
		}
		if err = os.MkdirAll(p, 0o700); err != nil {
			return nil, err
		}
	}
	return &HostManager{
		layout:  l,
		cfg:     cfg,
		pending: make(map[fileContent]*publication),
	}, nil
}

func (m *HostManager) Layout() Layout {
	return m.layout
}

func (m *HostManager) ResolveImageBoot(ctx context.Context, meta ImageStorageMeta) (ImageBootFiles, error) {
	if err := ctx.Err(); err != nil {
		return ImageBootFiles{}, err
	}
	var out ImageBootFiles
	var err error
	if out.KernelPath, err = m.layout.ResolveSafe(meta.KernelPath); err != nil {
		return ImageBootFiles{}, err
	}
	if out.InitramfsPath, err = m.layout.ResolveSafe(meta.InitramfsPath); err != nil {
		return ImageBootFiles{}, err
	}
	if out.RootEROFSPath, err = m.layout.ResolveSafe(meta.RootEROFS); err != nil {
		return ImageBootFiles{}, err
	}
	if len(meta.Layers) > 0 {
		out.DataLayerPaths = make([]string, 0, len(meta.Layers))
		for _, layer := range meta.Layers {
			p, err := m.layout.ResolveSafe(layer.Path)
			if err != nil {
				return ImageBootFiles{}, err
			}
			out.DataLayerPaths = append(out.DataLayerPaths, p)
		}
	}
	return out, nil
}

func (m *HostManager) RemoveImage(ctx context.Context, digest string, unusedDiffIDs []string) error {
	m.images.Lock()
	defer m.images.Unlock()
	dir, err := m.layout.ImageDir(digest)
	if err != nil {
		return err
	}
	paths := []string{dir}
	for _, id := range unusedDiffIDs {
		p, err := m.layout.LayerPath(id)
		if err != nil {
			return err
		}
		paths = append(paths, p)
	}
	for _, p := range paths {
		if err := remove(ctx, p); err != nil {
			return err
		}
	}
	return nil
}

func (m *HostManager) RemoveSnapshot(ctx context.Context, id string) error {
	dir, err := m.layout.SnapshotDir(id)
	if err != nil {
		return err
	}
	return remove(ctx, dir)
}

func (m *HostManager) RemoveInstanceVolume(ctx context.Context, id string) error {
	dir, err := m.layout.InstanceDir(id)
	if err != nil {
		return err
	}
	return remove(ctx, dir)
}

func (m *HostManager) CleanStaging(ctx context.Context) error {
	for _, area := range []struct {
		dir    string
		prefix string
	}{
		{"staging", ""},
		{"images", ".image-"},
		{"snapshots", ".snapshot-"},
	} {
		dir, err := m.layout.ResolveSafe(area.dir)
		if err != nil {
			return err
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if !strings.HasPrefix(entry.Name(), area.prefix) {
				continue
			}
			if err := remove(ctx, filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func remove(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := removeTree(path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func removeTree(dir string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return os.Remove(dir)
	}
	f, err := os.OpenFile(dir, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	if err = f.Chmod(0o700); err != nil {
		return err
	}
	return os.RemoveAll(dir)
}
