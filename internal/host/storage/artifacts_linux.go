package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"syscall"

	"github.com/woxQAQ/silo/internal/fsutil"
)

// CompleteCaptureFiles reports whether every capture payload has a frozen digest.
// The publication manifest is stored separately from the payload it describes.
func CompleteCaptureFiles(files map[string]string) bool {
	if len(files) != len(restoreNames) {
		return false
	}
	for _, name := range restoreNames {
		if files[captureFilePath(name)] == "" {
			return false
		}
	}
	return true
}

// CompleteCaptureFileStats reports whether every capture payload has a pinned
// sealed inode identity (dev, ino, mode, size, mtime).
func CompleteCaptureFileStats(stats map[string]fsutil.FileStat) bool {
	if len(stats) != len(restoreNames) {
		return false
	}
	for _, name := range restoreNames {
		st, ok := stats[captureFilePath(name)]
		if !ok || st.Inode == 0 || st.Size <= 0 {
			return false
		}
	}
	return true
}

// StatCaptureFiles records the sealed (dev, ino, mode, size, mtime) identity of
// every capture payload under root without reading file contents.
func StatCaptureFiles(root string) (map[string]fsutil.FileStat, error) {
	stats := make(map[string]fsutil.FileStat, len(restoreNames))
	for _, name := range restoreNames {
		key := captureFilePath(name)
		st, err := statRestoreFile(filepath.Join(root, key), nil, -1, false)
		if err != nil {
			return nil, err
		}
		stats[key] = st
	}
	return stats, nil
}

// SnapshotSource binds a sealed snapshot directory to its recorded manifest
// digests, file inode stats, and expected RAM size.
type SnapshotSource struct {
	Path        string
	Directory   fsutil.FileIdentity
	Files       map[string]string
	FileStats   map[string]fsutil.FileStat
	MemoryBytes uint64
}

func verifySnapshotDirectory(path string, identity fsutil.FileIdentity) error {
	dir, err := OpenCaptureDir(path)
	if errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ELOOP) {
		return fmt.Errorf("%w: %s: %w", ErrCaptureBoundaryChanged, path, err)
	}
	if err != nil {
		return err
	}
	info, err := dir.Stat()
	if err = errors.Join(err, dir.Close()); err != nil {
		return err
	}
	if fsutil.IdentityOf(info) != identity {
		return fmt.Errorf("%w: snapshot directory %s", ErrCaptureBoundaryChanged, path)
	}
	return nil
}

// VerifyRestoreSourceIdentity verifies the published directory and every sealed
// payload's (dev, ino, mode, size, mtime) without reading or hashing payload bytes.
// Used on the clone hot path to preserve demand paging and reflink/hardlink latency.
func VerifyRestoreSourceIdentity(src SnapshotSource) error {
	if len(src.Files) > 0 && !CompleteCaptureFiles(src.Files) {
		return errors.New("restore source payload digest set incomplete")
	}
	if !CompleteCaptureFileStats(src.FileStats) {
		return errors.New("restore source payload stat set incomplete")
	}
	if err := verifySnapshotDirectory(src.Path, src.Directory); err != nil {
		return err
	}
	for _, name := range restoreNames {
		key := captureFilePath(name)
		want := src.FileStats[key]
		got, err := statRestoreFile(filepath.Join(src.Path, key), &want, want.Size, false)
		if err != nil {
			return err
		}
		if name == "memory-ranges" && uint64(got.Size) != src.MemoryBytes {
			return fmt.Errorf("restore source memory size mismatch: got %d want %d", got.Size, src.MemoryBytes)
		}
	}
	return nil
}

// VerifyRestoreSourceFiles performs full SHA-256 content verification of the
// published directory, its payload digests, and saved RAM topology.
// Used for offline diagnostics (doctor) and external snapshot verification.
func VerifyRestoreSourceFiles(path string, identity fsutil.FileIdentity, files map[string]string, memoryBytes uint64) error {
	if !CompleteCaptureFiles(files) {
		return errors.New("restore source payload digest set incomplete")
	}
	if err := verifySnapshotDirectory(path, identity); err != nil {
		return err
	}
	if err := VerifyFiles(path, files); err != nil {
		return err
	}
	return ValidateCOWTopology(filepath.Join(path, "ch"), memoryBytes)
}
