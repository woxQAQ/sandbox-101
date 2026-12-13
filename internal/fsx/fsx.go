// Package fsx provides symlink-safe, atomic filesystem helpers, reflink/sparse
// copy and digest primitives, and inode/extent inspection. Linux-only
// primitives return [ErrUnsupported] on other platforms.
package fsx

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
)

const (
	// DigestPrefixSHA256 identifies standard full-file SHA-256 digests.
	DigestPrefixSHA256 = "sha256:"
	// DigestPrefixSparseV1 identifies canonical 64 KiB fixed-block sparse SHA-256 digests.
	DigestPrefixSparseV1 = "sparse-sha256-v1:"
)

var (
	// ErrNotRegularFile reports that an opened path is not a regular file.
	ErrNotRegularFile = errors.New("regular file required")
	// ErrNotPrivateFile reports that an opened file is not a mode-0600 regular
	// file owned by the current effective user.
	ErrNotPrivateFile = errors.New("private regular file required")
	// ErrFileTooLarge reports that a regular file exceeded its bounded read limit.
	ErrFileTooLarge = errors.New("file exceeds bounded size")
	// ErrUnsupported reports filesystem operations that require Linux kernel support.
	ErrUnsupported = errors.New("fsx operation unsupported on this platform")
)

// FileIdentity pins an observed inode and mode. It is evidence for the exact
// object; the caller separately determines whether an effect is authorized.
type FileIdentity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
	Mode   uint32 `json:"mode"`
}

// FileStat pins an immutable regular file's device, inode, mode, size, and
// modification timestamp (nanosecond precision) without reading its bytes.
type FileStat struct {
	Device          uint64 `json:"device"`
	Inode           uint64 `json:"inode"`
	Mode            uint32 `json:"mode"`
	Size            int64  `json:"size"`
	ModTimeUnixNano int64  `json:"mtime_ns"`
}

// FileExtentStats summarizes logical size, block allocation, and FIEMAP
// shared vs. exclusive extent coverage for a regular file.
type FileExtentStats struct {
	LogicalBytes   int64 `json:"logical_bytes"`
	AllocatedBytes int64 `json:"allocated_bytes"`
	SharedBytes    int64 `json:"shared_bytes"`
	ExclusiveBytes int64 `json:"exclusive_bytes"`
	ExtentCount    int   `json:"extent_count"`
	FIEMAPOK       bool  `json:"fiemap_ok"`
}

// ExclusiveRatio returns the fraction of mapped extent bytes that are exclusive
// (not shared via reflink). Returns 0 when FIEMAP data is unavailable or empty.
func (s FileExtentStats) ExclusiveRatio() float64 {
	total := s.SharedBytes + s.ExclusiveBytes
	if !s.FIEMAPOK || total <= 0 {
		return 0
	}
	return float64(s.ExclusiveBytes) / float64(total)
}

// ReflinkStatus classifies whether FICLONE works between two directories.
type ReflinkStatus string

const (
	ReflinkSupported   ReflinkStatus = "supported"
	ReflinkUnsupported ReflinkStatus = "unsupported"
	ReflinkCrossDevice ReflinkStatus = "cross-device"
)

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
	return DigestPrefixSHA256 + hex.EncodeToString(h.Sum(nil)), nil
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
	return DigestPrefixSHA256 + hex.EncodeToString(hash.Sum(nil)), nil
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
	_, err := CopyFileReflink(src, dst, mode)
	return err
}

// DirRegularBytes sums the byte sizes of all regular files under root.
// Missing directories, unreadable entries, directories, and symlinks are ignored.
func DirRegularBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, statErr := d.Info(); statErr == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total
}

// FitsDisk reports whether needBytes fits within freeBytes after accounting for
// heldBytes and safetyBytes, without signed integer overflow.
func FitsDisk(heldBytes, freeBytes, safetyBytes, needBytes int64) bool {
	if heldBytes < 0 || freeBytes < 0 || safetyBytes < 0 || needBytes < 0 {
		return false
	}
	if heldBytes > freeBytes {
		return false
	}
	rem := freeBytes - heldBytes
	if safetyBytes > rem {
		return false
	}
	return needBytes <= rem-safetyBytes
}
