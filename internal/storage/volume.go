package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func (m *HostManager) PrepareWritableVolume(ctx context.Context, instanceID string, diskMiB uint32) (WritableVolume, error) {
	if diskMiB == 0 {
		return WritableVolume{}, errors.New("writable volume size must be positive")
	}
	return m.stageVolume(ctx, instanceID, false, func(path string) (err error) {
		disk, err := createDisk(path)
		if err != nil {
			return err
		}
		defer func() {
			err = errors.Join(err, disk.Close())
		}()
		if err := disk.Truncate(int64(diskMiB) << 20); err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, m.cfg.MkfsExt4Binary, "-q", "-F", path)
		if err := cmd.Run(); err != nil {
			return errors.Join(ctx.Err(), fmt.Errorf("format ext4: %w", err))
		}
		return disk.Sync()
	})
}

func (m *HostManager) CloneInstanceVolume(ctx context.Context, targetInstanceID, sourceInstanceID string) (WritableVolume, error) {
	if err := ctx.Err(); err != nil {
		return WritableVolume{}, err
	}
	source, err := m.layout.InstanceWritablePath(sourceInstanceID)
	if err != nil {
		return WritableVolume{}, err
	}
	return m.stageVolume(ctx, targetInstanceID, true, func(path string) error {
		_, err := cloneFile(ctx, source, path)
		return err
	})
}

func (m *HostManager) CloneSnapshotVolume(ctx context.Context, targetInstanceID, snapshotID string) (WritableVolume, error) {
	if err := ctx.Err(); err != nil {
		return WritableVolume{}, err
	}
	source, err := m.layout.SnapshotWritablePath(snapshotID)
	if err != nil {
		return WritableVolume{}, err
	}
	return m.stageVolume(ctx, targetInstanceID, false, func(path string) error {
		_, err := cloneFile(ctx, source, path)
		return err
	})
}

func (m *HostManager) stageVolume(ctx context.Context, id string, withBacking bool, build func(string) error) (volume WritableVolume, err error) {
	if err := ctx.Err(); err != nil {
		return WritableVolume{}, err
	}
	dest, err := m.layout.InstanceWritablePath(id)
	if err != nil {
		return WritableVolume{}, err
	}
	dir, err := m.layout.NewStagingDir("volume-")
	if err != nil {
		return WritableVolume{}, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, removeTree(dir))
		}
	}()
	path := filepath.Join(dir, filepath.Base(dest))
	if err := build(path); err != nil {
		return WritableVolume{}, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return WritableVolume{}, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return WritableVolume{}, errors.New("invalid writable disk")
	}
	var backingDir string
	if withBacking {
		if err := os.Mkdir(filepath.Join(dir, "backing"), 0o700); err != nil {
			return WritableVolume{}, err
		}
		backingDir = filepath.Join(filepath.Dir(dest), "backing")
	}
	if err := ctx.Err(); err != nil {
		return WritableVolume{}, err
	}
	if err := publish(dir, filepath.Dir(dest)); err != nil {
		return WritableVolume{}, err
	}
	return WritableVolume{
		InstanceID: id,
		Dir:        filepath.Dir(dest),
		DiskPath:   dest,
		BackingDir: backingDir,
		SizeBytes:  uint64(info.Size()),
	}, nil
}

func createDisk(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR|unix.O_NOFOLLOW, 0o600)
}

func cloneFile(ctx context.Context, source, dest string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	src, err := regular(source)
	if err != nil {
		return false, err
	}
	defer func() {
		_ = src.Close()
	}()
	dst, err := createDisk(dest)
	if err != nil {
		return false, err
	}
	err = unix.IoctlFileClone(int(dst.Fd()), int(src.Fd()))
	reflink := err == nil
	switch err {
	case unix.EXDEV, unix.EOPNOTSUPP, unix.ENOTTY, unix.EINVAL, unix.ENOSYS:
		err = copySparse(ctx, src, dst)
	}
	if err == nil {
		err = dst.Sync()
	}
	if err := errors.Join(err, dst.Close(), ctx.Err()); err != nil {
		return false, errors.Join(err, os.Remove(dest))
	}
	return reflink, nil
}

func copySparse(ctx context.Context, src, dst *os.File) error {
	info, err := src.Stat()
	if err != nil {
		return err
	}
	// Set the logical length even when the last extent is a hole.
	size := info.Size()
	if err := dst.Truncate(size); err != nil {
		return err
	}
	buf := make([]byte, 128<<10)
	for off := int64(0); off < size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		start, end, err := dataExtent(src, off, size)
		if err != nil {
			return err
		}
		for start < end {
			if err := ctx.Err(); err != nil {
				return err
			}
			chunk := buf[:min(int64(len(buf)), end-start)]
			if _, err := src.ReadAt(chunk, start); err != nil {
				return err
			}
			// Filesystems may report the whole file as a single data extent.
			if len(bytes.Trim(chunk, "\x00")) != 0 {
				if _, err := dst.WriteAt(chunk, start); err != nil {
					return err
				}
			}
			start += int64(len(chunk))
		}
		off = end
	}
	return nil
}

func dataExtent(src *os.File, off, size int64) (int64, int64, error) {
	start, err := unix.Seek(int(src.Fd()), off, unix.SEEK_DATA)
	switch err {
	case unix.ENXIO:
		return size, size, nil
	case unix.EINVAL, unix.EOPNOTSUPP:
		return off, size, nil
	case nil:
		end, err := unix.Seek(int(src.Fd()), start, unix.SEEK_HOLE)
		return start, end, err
	default:
		return 0, 0, err
	}
}
