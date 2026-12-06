package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"syscall"

	"github.com/woxQAQ/haven/internal/fsutil"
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

// VerifyRestoreSourceFiles checks the published directory, its payload digests
// and the saved RAM topology against the frozen restore inputs.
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
