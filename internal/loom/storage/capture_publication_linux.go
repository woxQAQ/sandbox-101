package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/haven/internal/fsutil"
)

// ErrCaptureBoundaryChanged means the retained directory proof no longer matches.
var ErrCaptureBoundaryChanged = errors.New("capture directory identity changed")

// PublicationDirectory locates the original publication inode before or after
// rename. The caller checks its durable sync proof before accepting a final path.
func (c *CaptureBoundary) PublicationDirectory(final string) (string, error) {
	parent, err := c.Open()
	if err != nil {
		return "", err
	}
	if err = parent.Close(); err != nil {
		return "", err
	}
	if err = verifySnapshotDirectory(final, c.SnapshotDirIdentity); !errors.Is(err, os.ErrNotExist) {
		return final, err
	}
	stage := filepath.Join(c.Path, "publication")
	return stage, verifySnapshotDirectory(stage, c.SnapshotDirIdentity)
}

// SealPublication writes the supplied manifest into the original publication
// directory and syncs its sealed contents before the caller records completion.
func (c *CaptureBoundary) SealPublication(directory string, manifest []byte) error {
	if err := verifySnapshotDirectory(directory, c.SnapshotDirIdentity); err != nil {
		return err
	}
	if err := fsutil.AtomicWrite(filepath.Join(directory, "manifest.json"), manifest, 0o600); err != nil {
		return err
	}
	if err := SealTree(directory); err != nil {
		return err
	}
	return SyncTree(directory)
}

// Publish moves the sealed directory to its frozen snapshot destination. A
// retry after rename verifies the same inode and repeats both directory syncs.
func (c *CaptureBoundary) Publish(final string) error {
	dir, name := filepath.Dir(final), filepath.Base(final)
	if !filepath.IsAbs(final) || filepath.Clean(final) != final || filepath.Base(dir) != "snapshots" || !ValidResourceID(name, "snap-") {
		return fmt.Errorf("invalid snapshot destination %q", final)
	}
	parent, err := c.Open()
	if err != nil {
		return err
	}
	defer func() {
		_ = parent.Close()
	}()
	root, err := OpenCaptureDir(filepath.Dir(dir))
	if err != nil {
		return err
	}
	defer func() {
		_ = root.Close()
	}()
	dest, err := captureChild(root, "snapshots", 0o700)
	if err != nil {
		return err
	}
	defer func() {
		_ = dest.Close()
	}()
	if err := root.Sync(); err != nil {
		return err
	}
	if err := verifySnapshotDirectory(final, c.SnapshotDirIdentity); errors.Is(err, os.ErrNotExist) {
		if err := verifySnapshotDirectory(filepath.Join(c.Path, "publication"), c.SnapshotDirIdentity); err != nil {
			return err
		}
		if err := unix.Renameat2(int(parent.Fd()), "publication", int(dest.Fd()), name, unix.RENAME_NOREPLACE); err != nil {
			return err
		}
		if err := verifySnapshotDirectory(final, c.SnapshotDirIdentity); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), dest.Sync())
}
