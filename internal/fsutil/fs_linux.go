// Package fsutil provides symlink-safe, atomic filesystem helpers and inode
// identity primitives shared across Haven persistence and host execution.
package fsutil

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// FileIdentity pins an observed inode and mode. It is evidence for the exact
// object; the caller separately determines whether an effect is authorized.
type FileIdentity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
	Mode   uint32 `json:"mode"`
}

// IdentityOf captures the device, inode and mode from an os.FileInfo.
func IdentityOf(info os.FileInfo) FileIdentity {
	stat := info.Sys().(*syscall.Stat_t)
	return FileIdentity{
		Device: uint64(stat.Dev),
		Inode:  stat.Ino,
		Mode:   uint32(info.Mode()),
	}
}

// ValidResourceID checks the canonical "<prefix><32-hex>" identifier syntax.
func ValidResourceID(id, prefix string) bool {
	if !strings.HasPrefix(id, prefix) || len(id) != len(prefix)+32 {
		return false
	}
	_, err := hex.DecodeString(id[len(prefix):])
	return err == nil
}

// DeletionIntent is an exact inode receipt for a file or directory tree.
// Its existence does not grant deletion authority; the control plane commits
// it after checking reachability.
type DeletionIntent struct {
	Format int                     `json:"format"`
	Path   string                  `json:"path"`
	Dir    bool                    `json:"directory"`
	Nodes  map[string]FileIdentity `json:"nodes"`
}

// OpenDir resolves every path component without following symlinks, including
// ancestors. Returned file descriptors authorize subsequent openat/stat checks.
func OpenDir(path string) (*os.File, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, fmt.Errorf("invalid directory path")
	}
	fd, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	for component := range strings.SplitSeq(strings.TrimPrefix(path, "/"), "/") {
		if component == "" {
			continue
		}
		next, x := unix.Openat(fd, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		_ = unix.Close(fd)
		if x != nil {
			return nil, x
		}
		fd = next
	}
	return os.NewFile(uintptr(fd), path), nil
}

// SyncDir fsyncs a directory so renames and unlinks inside it are durable.
func SyncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// WriteJSON atomically writes indented JSON with mode 0600 and fsyncs both the
// file and its parent directory.
func WriteJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return AtomicWrite(path, b, 0o600)
}

// AtomicWrite writes bytes to a temp file in the destination directory, fsyncs,
// atomically renames into place, and fsyncs the parent directory.
func AtomicWrite(path string, b []byte, mode os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".pending-")
	if err != nil {
		return err
	}
	name := f.Name()
	defer func() {
		_ = os.Remove(name)
	}()
	if err = f.Chmod(mode); err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	ce := f.Close()
	if err == nil {
		err = ce
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(path))
}

// ReadJSON reads and unmarshals a JSON file.
func ReadJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// DigestFile computes the "sha256:<hex>" digest of a file.
func DigestFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = f.Close()
	}()
	h := sha256.New()
	if _, err = io.Copy(h, f); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

type contextReader struct {
	io.Reader

	ctx context.Context
}

func (reader contextReader) Read(data []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.Reader.Read(data)
}

// DigestFileContext computes the "sha256:<hex>" digest of a file while honoring ctx.
func DigestFileContext(ctx context.Context, path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = file.Close()
	}()
	hash := sha256.New()
	if _, err = io.Copy(hash, contextReader{
		Reader: file,
		ctx:    ctx,
	}); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(hash.Sum(nil)), nil
}

// Regular verifies that path refers directly (no symlink) to a regular file.
func Regular(path string) error {
	s, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !s.Mode().IsRegular() {
		return fmt.Errorf("not a regular file: %s", path)
	}
	return nil
}

// CopyFile first attempts a filesystem reflink clone, otherwise copies sparse extents.
// Its caller must keep the source stable until it returns. It deliberately does
// not fsync: snapshot capture must resume the source before publication syncing.
func CopyFile(src, dst string, mode os.FileMode) error {
	fd, err := unix.Open(src, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	in := os.NewFile(uintptr(fd), src)
	defer func() {
		_ = in.Close()
	}()
	st, err := in.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return fmt.Errorf("not a regular file: %s", src)
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_RDWR, mode)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = out.Close()
		if !ok {
			_ = os.Remove(dst)
		}
	}()
	if err = unix.IoctlFileClone(int(out.Fd()), int(in.Fd())); err != nil {
		if err = CopySparseFD(out, in, st.Size()); err != nil {
			return err
		}
	}
	if err = out.Chmod(mode); err != nil {
		return err
	}
	if err = out.Close(); err != nil {
		return err
	}
	ok = true
	return nil
}

// CopySparseFD copies data extents from in to out, preserving sparse holes.
func CopySparseFD(out, in *os.File, size int64) error {
	if err := out.Truncate(size); err != nil {
		return err
	}
	for pos := int64(0); pos < size; {
		data, err := unix.Seek(int(in.Fd()), pos, unix.SEEK_DATA)
		if errors.Is(err, syscall.ENXIO) {
			break
		}
		if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) {
			data = pos
		} else if err != nil {
			return err
		}
		end, err := unix.Seek(int(in.Fd()), data, unix.SEEK_HOLE)
		if err != nil {
			end = size
		}
		if end > size {
			end = size
		}
		if _, err := in.Seek(data, io.SeekStart); err != nil {
			return err
		}
		if _, err := out.Seek(data, io.SeekStart); err != nil {
			return err
		}
		if _, err := io.CopyN(out, in, end-data); err != nil {
			return err
		}
		pos = end
	}
	return nil
}

// SyncTree fsyncs every regular file and directory below root bottom-up.
func SyncTree(root string) error {
	var dirs []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, p)
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("nonregular artifact %s", p)
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		err = f.Sync()
		return errors.Join(err, f.Close())
	})
	if err != nil {
		return err
	}
	for _, dir := range slices.Backward(dirs) {
		if err = SyncDir(dir); err != nil {
			return err
		}
	}
	return nil
}

// SealTree locks directory modes to 0700 and regular files to 0444 (root-owned when euid==0).
func SealTree(root string) error {
	return filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.Chmod(p, 0o700)
		}
		if err = os.Chown(p, 0, 0); err != nil && os.Geteuid() == 0 {
			return err
		}
		return os.Chmod(p, 0o444)
	})
}

// HashTree hashes all regular files under root except manifest.json.
func HashTree(root string) (map[string]string, error) {
	m := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("nonregular snapshot artifact")
		}
		rel, _ := filepath.Rel(root, p)
		if rel == "manifest.json" {
			return nil
		}
		h, err := DigestFile(p)
		if err == nil {
			m[rel] = h
		}
		return err
	})
	return m, err
}

// VerifyFiles checks that every relative regular file under root matches its expected sha256 digest.
func VerifyFiles(root string, files map[string]string) error {
	for rel, want := range files {
		if filepath.IsAbs(rel) || rel == "." || strings.Contains(rel, "\\") || filepath.Clean(rel) != rel ||
			strings.HasPrefix(rel, "../") {
			return fmt.Errorf("invalid artifact path")
		}
		path := filepath.Join(root, rel)
		if err := Regular(path); err != nil {
			return err
		}
		got, err := DigestFile(path)
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("checksum mismatch: %s", rel)
		}
	}
	return nil
}

// FreeBytes reports unprivileged available bytes on the filesystem containing path.
func FreeBytes(path string) (int64, error) {
	var s unix.Statfs_t
	err := unix.Statfs(path, &s)
	return int64(s.Bavail) * int64(s.Bsize), err
}
