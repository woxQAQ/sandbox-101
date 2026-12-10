package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsutil"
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
// directory, syncs its sealed contents, and releases cold page-cache pages for
// large snapshot payloads before the caller records completion.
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
	if err := SyncTree(directory); err != nil {
		return err
	}
	// Advisory page-cache eviction after fsync so hashing and sealing cold
	// snapshots do not evict active VMs' working sets. The publication directory
	// is private and unpublished, so no running VM shares these inodes yet.
	for _, rel := range []string{"disk.raw", filepath.Join("ch", "memory-ranges")} {
		_ = fsutil.DropPageCache(filepath.Join(directory, rel))
	}
	return nil
}

func validSnapshotPublishTarget(parentName, name string) bool {
	switch parentName {
	case "snapshots":
		return ValidResourceID(name, "snap-") || ValidResourceID(name, "ckpt-")
	case "goldens":
		return ValidResourceID(name, "gold-")
	default:
		return false
	}
}

// Publish moves the sealed directory to its frozen snapshot destination. A
// retry after rename verifies the same inode and repeats both directory syncs.
func (c *CaptureBoundary) Publish(final string) error {
	dir, name := filepath.Dir(final), filepath.Base(final)
	parentName := filepath.Base(dir)
	if !filepath.IsAbs(final) || filepath.Clean(final) != final || !validSnapshotPublishTarget(parentName, name) {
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
	dest, err := captureChild(root, parentName, 0o700)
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
		if err := renameNoReplace(int(parent.Fd()), "publication", int(dest.Fd()), name); err != nil {
			return fmt.Errorf("publish snapshot directory %s: %w", name, err)
		}
		if err := verifySnapshotDirectory(final, c.SnapshotDirIdentity); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), dest.Sync())
}

// renameNoReplace moves oldPath to newPath without replacing an existing entry.
// When the filesystem does not implement renameat2 flags (for example FUSE
// filesystems such as bindfs that return EINVAL/ENOSYS/EOPNOTSUPP), we check
// absence on the pinned destination directory descriptor before calling renameat.
func renameNoReplace(oldDirFD int, oldPath string, newDirFD int, newPath string) error {
	err := unix.Renameat2(oldDirFD, oldPath, newDirFD, newPath, unix.RENAME_NOREPLACE)
	if !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EOPNOTSUPP) {
		return err
	}
	var st unix.Stat_t
	if statErr := unix.Fstatat(newDirFD, newPath, &st, unix.AT_SYMLINK_NOFOLLOW); statErr == nil {
		return unix.EEXIST
	} else if !errors.Is(statErr, unix.ENOENT) {
		return statErr
	}
	return unix.Renameat(oldDirFD, oldPath, newDirFD, newPath)
}
