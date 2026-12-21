package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/types"
)

// Resolve every component without following links, including the configured roots.
func openInstanceFile(parent int, path string, flags int) (*os.File, error) {
	resolve := uint64(unix.RESOLVE_NO_SYMLINKS)
	if parent != unix.AT_FDCWD {
		resolve |= unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV
	}
	fd, err := unix.Openat2(parent, path, &unix.OpenHow{
		Flags:   uint64(flags | unix.O_CLOEXEC),
		Resolve: resolve,
	})
	if err != nil {
		return nil, &os.PathError{
			Op:   "openat2",
			Path: path,
			Err:  err,
		}
	}
	return os.NewFile(uintptr(fd), path), nil
}

func writeCgroupFile(dir *os.File, name, value string) error {
	f, err := openInstanceFile(int(dir.Fd()), name, unix.O_WRONLY)
	if err != nil {
		return err
	}
	_, err = f.WriteString(value)
	return errors.Join(err, f.Close())
}

func (m *CloudHypervisorManager) createCgroup(path string, shape types.Shape) (*os.File, error) {
	if !validPath(path) || filepath.Dir(path) != m.cfg.CgroupRoot {
		return nil, errors.New("invalid cgroup leaf path")
	}
	if shape.VCPUs == 0 || shape.MemoryMiB == 0 {
		return nil, errors.New("invalid cgroup dimensions")
	}
	root, err := openInstanceFile(unix.AT_FDCWD, m.cfg.CgroupRoot, unix.O_DIRECTORY)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = root.Close()
	}()
	name := filepath.Base(path)
	fd := int(root.Fd())
	if err := unix.Mkdirat(fd, name, 0o755); err != nil {
		return nil, fmt.Errorf("create cgroup %q: %w", path, err)
	}
	dir, err := openInstanceFile(fd, name, unix.O_DIRECTORY)
	if err == nil {
		err = m.configureCgroup(dir, shape)
		if err == nil {
			return dir, nil
		}
		err = errors.Join(err, dir.Close())
	}
	return nil, errors.Join(err, unix.Unlinkat(fd, name, unix.AT_REMOVEDIR))
}

func (m *CloudHypervisorManager) configureCgroup(dir *os.File, shape types.Shape) error {
	limits := m.cfg.CgroupLimits
	memory := uint64(shape.MemoryMiB) + uint64(limits.MemoryOverheadMiB)
	const period = 100000
	settings := map[string]string{
		"memory.max":      strconv.FormatUint(memory<<20, 10),
		"memory.swap.max": "0",
		"cpu.max":         fmt.Sprintf("%d %d", uint64(shape.VCPUs)*period, period),
		"cpu.weight":      fmt.Sprint(limits.CPUWeight),
		"pids.max":        fmt.Sprint(limits.PidsMax),
	}
	for name, value := range settings {
		if err := writeCgroupFile(dir, name, value); err != nil {
			return err
		}
	}
	// The kernel bounds burst by quota, so cpu.max must be set first.
	if limits.CPUBurstUs != 0 {
		if err := writeCgroupFile(dir, "cpu.max.burst", fmt.Sprint(limits.CPUBurstUs)); err != nil {
			return err
		}
	}
	if m.cfg.IOMax != "" {
		return writeCgroupFile(dir, "io.max", m.cfg.IOMax)
	}
	return nil
}

func readCgroupFile(dir *os.File, name string) (string, error) {
	f, err := openInstanceFile(int(dir.Fd()), name, unix.O_RDONLY)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = f.Close()
	}()
	data, err := io.ReadAll(f)
	return string(data), err
}

// A paused VMM writes its full guest memory image through buffered file I/O.
// Temporarily double memory.max to absorb dirty page cache while pinning
// memory.high at the normal ceiling so reclaim stays active without OOM kills.
func allowCapturePageCache(path string) (func() error, error) {
	dir, err := openInstanceFile(unix.AT_FDCWD, path, unix.O_DIRECTORY)
	if err != nil {
		return nil, err
	}
	rawMax, err := readCgroupFile(dir, "memory.max")
	if err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	rawMax = strings.TrimSpace(rawMax)
	if rawMax == "max" {
		if err := dir.Close(); err != nil {
			return nil, err
		}
		return func() error {
			return nil
		}, nil
	}
	normalMax, err := strconv.ParseUint(rawMax, 10, 64)
	if err != nil || normalMax == 0 || normalMax > math.MaxUint64/2 {
		return nil, errors.Join(errors.New("invalid cgroup memory.max"), dir.Close())
	}
	rawHigh, err := readCgroupFile(dir, "memory.high")
	if err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	rawHigh = strings.TrimSpace(rawHigh)
	setHigh := rawHigh == "max"
	if !setHigh {
		high, err := strconv.ParseUint(rawHigh, 10, 64)
		if err != nil {
			return nil, errors.Join(errors.New("invalid cgroup memory.high"), dir.Close())
		}
		setHigh = high > normalMax
	}
	captureMax := strconv.FormatUint(normalMax*2, 10)
	if err := writeCgroupFile(dir, "memory.max", captureMax); err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	if setHigh {
		if err := writeCgroupFile(dir, "memory.high", rawMax); err != nil {
			return nil, errors.Join(err, writeCgroupFile(dir, "memory.max", rawMax), dir.Close())
		}
	}
	return func() error {
		err := writeCgroupFile(dir, "memory.max", rawMax)
		if setHigh {
			err = errors.Join(err, writeCgroupFile(dir, "memory.high", rawHigh))
		}
		return errors.Join(err, dir.Close())
	}, nil
}

// An empty procs file alone cannot exclude live descendants. Missing or
// contradictory events must never be interpreted as an empty cgroup.
func cgroupState(dir *os.File) ([]string, bool, error) {
	procs, err := readCgroupFile(dir, "cgroup.procs")
	if err != nil {
		return nil, false, err
	}
	events, err := readCgroupFile(dir, "cgroup.events")
	if err != nil {
		return nil, false, err
	}
	value := ""
	for line := range strings.Lines(events) {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "populated" {
			continue
		}
		if value != "" || len(fields) != 2 {
			return nil, false, errors.New("ambiguous cgroup population")
		}
		value = fields[1]
	}
	if value != "0" && value != "1" {
		return nil, false, errors.New("unknown cgroup population")
	}
	return strings.Fields(procs), value == "1", nil
}

func verifyCgroup(path string, pid int) error {
	dir, err := openInstanceFile(unix.AT_FDCWD, path, unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	defer func() {
		_ = dir.Close()
	}()
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			return errors.New("expected a leaf cgroup")
		}
	}
	procs, populated, err := cgroupState(dir)
	if err != nil {
		return err
	}
	if pid <= 0 || !populated || len(procs) != 1 || procs[0] != strconv.Itoa(pid) {
		return errors.New("cgroup does not exclusively contain the VMM")
	}
	return nil
}

func (m *CloudHypervisorManager) destroyTarget(t DestroyTarget) (DestroyTarget, error) {
	if err := t.Validate(); err != nil {
		return DestroyTarget{}, err
	}
	want := m.target(t.InstanceID)
	if t.CgroupPath != "" && t.CgroupPath != want.CgroupPath {
		return DestroyTarget{}, errors.New("unexpected cgroup path")
	}
	if t.RunDir != "" && t.RunDir != want.RunDir || t.NetNSPath != "" && t.NetNSPath != want.NetNSPath {
		return DestroyTarget{}, errors.New("unexpected instance run paths")
	}
	want.BootID = t.BootID
	if r := t.Receipt; r != nil {
		if r.InstanceID != want.InstanceID || r.CgroupPath != want.CgroupPath || r.RunDir != want.RunDir || r.NetNSPath != want.NetNSPath {
			return DestroyTarget{}, errors.New("receipt does not match instance")
		}
		if r.Endpoints != (Endpoints{}) && r.Endpoints != instanceEndpoints(want.RunDir) {
			return DestroyTarget{}, errors.New("unexpected receipt endpoints")
		}
		if t.BootID != "" && r.BootID != "" && t.BootID != r.BootID {
			return DestroyTarget{}, errors.New("conflicting host boot IDs")
		}
		if want.BootID == "" {
			want.BootID = r.BootID
		}
	}
	return want, nil
}

// DestroyInstance retains all run artifacts until the kernel confirms drain.
func (m *CloudHypervisorManager) DestroyInstance(ctx context.Context, target DestroyTarget) error {
	t, err := m.destroyTarget(target)
	if err != nil {
		return err
	}
	ns, err := openNetNSMount(t)
	if err != nil {
		return err
	}
	if ns != nil {
		defer func() {
			_ = ns.Close()
		}()
	}
	if t.BootID != "" {
		boot, err := readBootID()
		if err != nil {
			return err
		}
		if boot != t.BootID {
			return removeRunDir(t.RunDir)
		}
	}
	if _, ok := ctx.Deadline(); !ok {
		timeout := m.cfg.GracefulShutdownTimeout
		if timeout <= 0 {
			timeout = DefaultGracefulShutdownTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	root, err := openInstanceFile(unix.AT_FDCWD, filepath.Dir(t.CgroupPath), unix.O_DIRECTORY)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrReleaseBlocked, err)
	}
	defer func() {
		_ = root.Close()
	}()
	name := filepath.Base(t.CgroupPath)
	if err := drainCgroup(ctx, root, name); err != nil {
		return fmt.Errorf("%w: %w", ErrReleaseBlocked, err)
	}
	if ns != nil {
		if err := unmountNetNS(ns); err != nil {
			return err
		}
	}
	if err := removeRunDir(t.RunDir); err != nil {
		return err
	}
	return removeDirectory(root, name)
}

func withOptionalDir(parent *os.File, name string, fn func(*os.File) error) error {
	dir, err := openInstanceFile(int(parent.Fd()), name, unix.O_DIRECTORY)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() {
		_ = dir.Close()
	}()
	return fn(dir)
}

func drainCgroup(ctx context.Context, root *os.File, name string) error {
	return withOptionalDir(root, name, func(dir *os.File) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := writeCgroupFile(dir, "cgroup.kill", "1"); err != nil {
			return err
		}
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			procs, populated, err := cgroupState(dir)
			if err != nil {
				return err
			}
			if len(procs) == 0 && !populated {
				return ctx.Err()
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
		}
	})
}

// The namespace itself may be a mount, but its parent must be on the
// configured run filesystem. Only the final component may cross mounts.
func openNetNSMount(t DestroyTarget) (*os.File, error) {
	root, err := openInstanceFile(unix.AT_FDCWD, filepath.Dir(t.RunDir), unix.O_DIRECTORY)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = root.Close()
	}()
	run, err := openInstanceFile(int(root.Fd()), filepath.Base(t.RunDir), unix.O_DIRECTORY)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = run.Close()
	}()
	fd, err := unix.Openat2(int(run.Fd()), filepath.Base(t.NetNSPath), &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_BENEATH,
	})
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), t.NetNSPath), nil
}

func unmountNetNS(ns *os.File) error {
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(ns.Fd()), &stat); err != nil {
		return err
	}
	if stat.Type != unix.NSFS_MAGIC {
		return nil // The launcher may have left an unmounted placeholder.
	}
	// Pin the mount through /proc so a pathname replacement cannot redirect umount.
	path := fmt.Sprintf("/proc/self/fd/%d", ns.Fd())
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	kind, err := unix.IoctlRetInt(int(f.Fd()), unix.NS_GET_NSTYPE)
	if err != nil {
		return err
	}
	if kind != unix.CLONE_NEWNET {
		return errors.New("unexpected namespace type")
	}
	return unix.Unmount(path, unix.MNT_DETACH)
}

func removeDirectory(parent *os.File, name string) error {
	err := unix.Unlinkat(int(parent.Fd()), name, unix.AT_REMOVEDIR)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func removeRunDir(path string) error {
	parent, err := openInstanceFile(unix.AT_FDCWD, filepath.Dir(path), unix.O_DIRECTORY)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() {
		_ = parent.Close()
	}()
	return removeRunTree(parent, filepath.Base(path))
}

// Stay on the run filesystem even when a stale or unrelated mount is present.
func removeRunTree(parent *os.File, name string) error {
	return withOptionalDir(parent, name, func(dir *os.File) error {
		entries, err := dir.ReadDir(-1)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.IsDir() {
				err = removeRunTree(dir, entry.Name())
			} else {
				err = unix.Unlinkat(int(dir.Fd()), entry.Name(), 0)
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		return removeDirectory(parent, name)
	})
}
