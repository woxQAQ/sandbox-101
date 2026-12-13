//go:build linux

package fsx

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// IdentityOf captures the device, inode and mode from an os.FileInfo.
func IdentityOf(info os.FileInfo) FileIdentity {
	stat := info.Sys().(*syscall.Stat_t)
	return FileIdentity{
		Device: uint64(stat.Dev),
		Inode:  stat.Ino,
		Mode:   uint32(info.Mode()),
	}
}

// StatOf captures the device, inode, mode, size, and mtime from an os.FileInfo.
func StatOf(info os.FileInfo) FileStat {
	stat := info.Sys().(*syscall.Stat_t)
	return FileStat{
		Device:          uint64(stat.Dev),
		Inode:           stat.Ino,
		Mode:            uint32(info.Mode()),
		Size:            info.Size(),
		ModTimeUnixNano: stat.Mtim.Nano(),
	}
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

// SyncDir fsyncs a directory descriptor so renames and unlinks inside it are durable.
func SyncDir(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), path)
	return errors.Join(file.Sync(), file.Close())
}

func isPrivateRegular(st unix.Stat_t) bool {
	return st.Mode&unix.S_IFMT == unix.S_IFREG && st.Mode&0o7777 == 0o600 && st.Uid == uint32(os.Geteuid())
}

// OpenPrivateFile opens path without following symlinks (using standard os.O_*
// flags combined with O_NOFOLLOW|O_CLOEXEC and mode 0600 on creation), verifies
// on the descriptor that it is a mode-0600 regular file owned by the current
// euid, and returns the opened file and its size in bytes.
func OpenPrivateFile(path string, flag int) (*os.File, int64, error) {
	var perm uint32
	if flag&os.O_CREATE != 0 {
		perm = 0o600
	}
	fd, err := unix.Open(path, flag|unix.O_NOFOLLOW|unix.O_CLOEXEC, perm)
	if err != nil {
		return nil, 0, err
	}
	file := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = file.Close()
		return nil, 0, err
	}
	if !isPrivateRegular(st) {
		_ = file.Close()
		return nil, 0, fmt.Errorf("%w: %s", ErrNotPrivateFile, path)
	}
	return file, st.Size, nil
}

// VerifyPrivateRegularFile opens path without following symlinks and verifies
// on the descriptor that it is a mode-0600 regular file owned by the current euid.
func VerifyPrivateRegularFile(path string) error {
	file, _, err := OpenPrivateFile(path, os.O_RDONLY)
	if err != nil {
		return err
	}
	return file.Close()
}

// ReadBoundedRegularFile opens path without following symlinks, checks that it
// is a regular file (and mode-0600 owned by euid when requirePrivate is true),
// and reads at most maxBytes bytes.
func ReadBoundedRegularFile(path string, maxBytes int64, requirePrivate bool) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() {
		_ = file.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("%w: %s", ErrNotRegularFile, path)
	}
	if requirePrivate && !isPrivateRegular(st) {
		return nil, fmt.Errorf("%w: %s", ErrNotPrivateFile, path)
	}
	body, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBytes {
		return nil, fmt.Errorf("%w: %s", ErrFileTooLarge, path)
	}
	return body, nil
}

// OpenRegularNonBlock opens path non-blockingly (preventing FIFO stalls) and
// verifies on the descriptor that it is a regular file.
func OpenRegularNonBlock(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = file.Close()
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = file.Close()
		return nil, fmt.Errorf("%w: %s", ErrNotRegularFile, path)
	}
	return file, nil
}

// OpenConfinedDir opens (and optionally creates) immediate child directory name
// under anchored parent without following symlinks or crossing mount points.
func OpenConfinedDir(parent *os.File, name string, create bool, mode os.FileMode) (*os.File, error) {
	if create {
		if err := unix.Mkdirat(int(parent.Fd()), name, uint32(mode)); err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, err
		}
	}
	fd, err := unix.Openat2(int(parent.Fd()), name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), filepath.Join(parent.Name(), name)), nil
}

// MkdirAt creates child directory name under anchored parent with permissions mode.
func MkdirAt(parent *os.File, name string, mode os.FileMode) error {
	return unix.Mkdirat(int(parent.Fd()), name, uint32(mode))
}

// IsTransientIOError reports whether err carries an OS errno that prevented
// reading without proving the target path is missing or structurally invalid
// (such as EIO, EACCES, or EMFILE). Non-errno errors and deterministic path
// failures (ENOENT, ENOTDIR, EISDIR, ELOOP) return false.
func IsTransientIOError(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case syscall.ENOENT, syscall.ENOTDIR, syscall.EISDIR, syscall.ELOOP:
		return false
	default:
		return true
	}
}

func openRegularNoFollow(path string) (*os.File, unix.Stat_t, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, unix.Stat_t{}, err
	}
	file := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = file.Close()
		return nil, unix.Stat_t{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = file.Close()
		return nil, unix.Stat_t{}, fmt.Errorf("not a regular file: %s", path)
	}
	return file, st, nil
}

// DropPageCache advises the kernel to evict clean cached pages for a regular file
// using POSIX_FADV_DONTNEED. Callers must fsync dirty data beforehand; unsupported
// filesystems are ignored.
func DropPageCache(path string) error {
	file, _, err := openRegularNoFollow(path)
	if err != nil {
		return err
	}
	defer func() {
		_ = file.Close()
	}()
	if err := unix.Fadvise(int(file.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil &&
		!errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EOPNOTSUPP) {
		return err
	}
	return nil
}

// CopyFileReflink behaves like CopyFile and additionally reports whether the
// kernel FICLONE reflink succeeded rather than falling back to sparse copy.
func CopyFileReflink(src, dst string, mode os.FileMode) (bool, error) {
	fd, err := unix.Open(src, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return false, err
	}
	in := os.NewFile(uintptr(fd), src)
	defer func() {
		_ = in.Close()
	}()
	st, err := in.Stat()
	if err != nil {
		return false, err
	}
	if !st.Mode().IsRegular() {
		return false, fmt.Errorf("not a regular file: %s", src)
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_RDWR, mode)
	if err != nil {
		return false, err
	}
	ok := false
	defer func() {
		_ = out.Close()
		if !ok {
			_ = os.Remove(dst)
		}
	}()
	reflinked := true
	if err = unix.IoctlFileClone(int(out.Fd()), int(in.Fd())); err != nil {
		reflinked = false
		if err = CopySparseFD(out, in, st.Size()); err != nil {
			return false, err
		}
	}
	if err = out.Chmod(mode); err != nil {
		return false, err
	}
	if err = out.Close(); err != nil {
		return false, err
	}
	ok = true
	return reflinked, nil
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

// FreeBytes reports unprivileged available bytes on the filesystem containing path.
func FreeBytes(path string) (int64, error) {
	var s unix.Statfs_t
	err := unix.Statfs(path, &s)
	return int64(s.Bavail) * int64(s.Bsize), err
}
