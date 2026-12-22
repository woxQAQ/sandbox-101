package runtime

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

var captureFiles = [...]string{"config.json", "state.json", "memory-ranges"}

// The VMM always writes to the same jail mount. Publish fresh inodes outside
// that mount so a later snapshot or an open VMM fd cannot mutate a backing file.
func (m *CloudHypervisorManager) SaveState(ctx context.Context, r InstanceReceipt, destDir string) (res SaveStateResult, err error) {
	if err := m.verifyProcess(r); err != nil {
		return SaveStateResult{}, err
	}
	capture := filepath.Join(r.RunDir, "capture")
	if !validPath(destDir) || capture == destDir {
		return SaveStateResult{}, errors.New("invalid capture destination")
	}
	api := vmmAPI{r}
	state, err := api.state(ctx)
	if err != nil {
		return SaveStateResult{}, err
	}
	if state != VMStatePaused {
		return SaveStateResult{}, errors.New("snapshot requires a paused VM")
	}
	if err := clearCapture(capture); err != nil {
		return SaveStateResult{}, err
	}
	restoreMemory, err := allowCapturePageCache(r.CgroupPath)
	if err != nil {
		return SaveStateResult{}, err
	}
	defer func() {
		// Unlink the jail's capture files before lowering memory.max so their
		// page cache is dropped before the kernel enforces the normal ceiling.
		err = errors.Join(err, clearCapture(capture), restoreMemory())
		if err != nil {
			res = SaveStateResult{}
		}
	}()
	if err := api.call(ctx, "vm.snapshot", map[string]string{
		"destination_url": "file:///capture",
	}, nil); err != nil {
		return SaveStateResult{}, err
	}
	if err := m.verifyProcess(r); err != nil {
		return SaveStateResult{}, err
	}
	if err := os.Mkdir(destDir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return SaveStateResult{}, err
	}
	dest, err := openInstanceFile(unix.AT_FDCWD, destDir, unix.O_DIRECTORY)
	if err != nil {
		return SaveStateResult{}, err
	}
	defer func() {
		_ = dest.Close()
	}()
	var total uint64
	for i, name := range captureFiles {
		size, err := exportFile(ctx, capture, dest, name)
		if err != nil {
			for _, written := range captureFiles[:i] {
				_ = unix.Unlinkat(int(dest.Fd()), written, 0)
			}
			return SaveStateResult{}, err
		}
		total += size
	}
	if err := dest.Sync(); err != nil {
		return SaveStateResult{}, err
	}
	return SaveStateResult{
		ConfigPath: filepath.Join(destDir, "config.json"),
		StatePath:  filepath.Join(destDir, "state.json"),
		MemoryPath: filepath.Join(destDir, "memory-ranges"),
		SizeBytes:  total,
	}, nil
}

func clearCapture(path string) error {
	dir, err := openInstanceFile(unix.AT_FDCWD, path, unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	defer func() {
		_ = dir.Close()
	}()
	for _, name := range captureFiles {
		if err := unix.Unlinkat(int(dir.Fd()), name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			return err
		}
	}
	return dir.Sync()
}

func exportFile(ctx context.Context, capture string, dest *os.File, name string) (size uint64, err error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	src, stat, err := openSnapshotFile(capture, name)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = src.Close()
	}()
	if stat.Nlink != 1 || stat.Size < 0 {
		return 0, errors.New("linked VMM capture artifact")
	}
	fd, err := unix.Openat(int(dest.Fd()), name, unix.O_CREAT|unix.O_EXCL|unix.O_RDWR|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return 0, err
	}
	output := os.NewFile(uintptr(fd), name)
	defer func() {
		err = errors.Join(err, output.Close())
		if err != nil {
			size = 0
			_ = unix.Unlinkat(int(dest.Fd()), name, 0)
		}
	}()
	err = unix.IoctlFileClone(fd, int(src.Fd()))
	switch err {
	case unix.EXDEV, unix.EOPNOTSUPP, unix.EINVAL, unix.ENOTTY, unix.ENOSYS:
		for remaining := stat.Size; remaining > 0; {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			n, err := io.CopyN(output, src, min(remaining, 8<<20))
			if err != nil {
				return 0, err
			}
			remaining -= n
		}
	case nil:
	default:
		return 0, err
	}
	if err := output.Chmod(0o400); err != nil {
		return 0, err
	}
	if err := output.Sync(); err != nil {
		return 0, err
	}
	return uint64(stat.Size), nil
}
