package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/types"
)

var (
	digestOK = types.IsSHA256Digest
	idOK     = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,127}$`).MatchString
)

type Layout struct {
	DataDir string
}

func NewLayout(dataDir string) (Layout, error) {
	if !filepath.IsAbs(dataDir) || filepath.Clean(dataDir) == "/" {
		return Layout{}, errors.New("expected absolute storage directory")
	}
	l := Layout{
		DataDir: filepath.Clean(dataDir),
	}
	if err := noLinks(l.DataDir); err != nil {
		return Layout{}, err
	}
	return l, nil
}

// The daemon owns the data tree. Workers only receive descriptors for their
// own scratch space and never select a publication or deletion path.
func noLinks(path string) error {
	for path != "/" && path != "." {
		info, err := os.Lstat(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil && info.Mode()&os.ModeSymlink != 0 {
			return errors.New("symlink in storage path")
		}
		path = filepath.Dir(path)
	}
	return nil
}

func (l Layout) ResolveSafe(rel string) (string, error) {
	if !filepath.IsLocal(rel) || filepath.Clean(rel) != rel || rel == "." || strings.ContainsRune(rel, 0) {
		return "", errors.New("invalid storage path")
	}
	p := filepath.Join(l.DataDir, rel)
	return p, noLinks(p)
}

func (l Layout) LayersDir() string {
	return filepath.Join(l.DataDir, "layers")
}

func (l Layout) ImagesDir() string {
	return filepath.Join(l.DataDir, "images")
}

func (l Layout) SnapshotsDir() string {
	return filepath.Join(l.DataDir, "snapshots")
}

func (l Layout) InstancesDir() string {
	return filepath.Join(l.DataDir, "instances")
}

func (l Layout) StagingDir() string {
	return filepath.Join(l.DataDir, "staging")
}

func (l Layout) LayerPath(id string) (string, error) {
	if !digestOK(id) {
		return "", errors.New("invalid layer digest")
	}
	return l.ResolveSafe("layers/" + id + ".erofs")
}

func (l Layout) ImageDir(id string) (string, error) {
	if !digestOK(id) {
		return "", errors.New("invalid image digest")
	}
	return l.ResolveSafe("images/" + id)
}

func (l Layout) SnapshotDir(id string) (string, error) {
	if !idOK(id) {
		return "", errors.New("invalid snapshot id")
	}
	return l.ResolveSafe("snapshots/" + id)
}

func (l Layout) SnapshotWritablePath(id string) (string, error) {
	if !idOK(id) {
		return "", errors.New("invalid snapshot id")
	}
	return l.ResolveSafe("snapshots/" + id + "/writable.ext4")
}

func (l Layout) InstanceDir(id string) (string, error) {
	if !idOK(id) {
		return "", errors.New("invalid instance id")
	}
	return l.ResolveSafe("instances/" + id)
}

func (l Layout) InstanceWritablePath(id string) (string, error) {
	if !idOK(id) {
		return "", errors.New("invalid instance id")
	}
	return l.ResolveSafe("instances/" + id + "/writable.img")
}

func (l Layout) NewStagingDir(prefix string) (string, error) {
	root, err := l.ResolveSafe("staging")
	if err != nil {
		return "", err
	}
	return os.MkdirTemp(root, prefix)
}

func relative(root, path string) string {
	rel, _ := filepath.Rel(root, path)
	return rel
}

func regular(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = errors.New("expected a regular file")
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(buf []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(buf)
}

func fileHash(ctx context.Context, path string) (string, error) {
	f, err := regular(path)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = f.Close()
	}()
	h := sha256.New()
	if _, err = io.Copy(h, contextReader{ctx, f}); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", h.Sum(nil)), nil
}

func syncDir(dir string) error {
	f, err := os.OpenFile(dir, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	return f.Sync()
}

func publish(dir, dest string) error {
	if err := syncDir(dir); err != nil {
		return err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, dir, unix.AT_FDCWD, dest, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	return syncDir(filepath.Dir(dest))
}

func sealRegular(path string) (uint64, error) {
	f, err := regular(path)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = f.Close()
	}()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() == 0 {
		return 0, fmt.Errorf("empty artifact file %s", info.Name())
	}
	if err := f.Chmod(0o400); err != nil {
		return 0, err
	}
	return uint64(info.Size()), f.Sync()
}
