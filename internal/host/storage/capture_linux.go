package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsutil"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

// CaptureBoundary pins the trusted operation parent and the private publication
// directory. Only its ch child is ever delegated to the VMM identity.
type CaptureBoundary struct {
	Path                string              `json:"path"`
	Parent              fsutil.FileIdentity `json:"parent"`
	SnapshotDirIdentity fsutil.FileIdentity `json:"publication"`
}

// OpenCaptureDir resolves every component without following links, including
// ancestors. Fds, rather than a prior pathname check, authorize later effects.
func OpenCaptureDir(path string) (*os.File, error) {
	return fsutil.OpenDir(path)
}

func captureChild(parent *os.File, name string, mode uint32) (*os.File, error) {
	if err := unix.Mkdirat(int(parent.Fd()), name, mode); err != nil && !errors.Is(err, unix.EEXIST) {
		return nil, err
	}
	fd, err := unix.Openat(int(parent.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func privateCaptureDir(f *os.File, mode os.FileMode) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) || st.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("incompatible capture parent ownership: %s", f.Name())
	}
	return f.Chmod(mode)
}

func PrepareCapture(r hosttypes.Resource, operation string) (*CaptureBoundary, error) {
	if !ValidResourceID(operation, "op-") {
		return nil, fmt.Errorf("invalid capture operation")
	}
	root, err := OpenCaptureDir(filepath.Join(r.Dir, "capture"))
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = root.Close()
	}()
	if err = privateCaptureDir(root, 0o711); err != nil {
		return nil, err
	}
	parent, err := captureChild(root, operation, 0o711)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = parent.Close()
	}()
	if err = privateCaptureDir(parent, 0o711); err != nil {
		return nil, err
	}
	ch, err := captureChild(parent, "ch", 0o700)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = ch.Close()
	}()
	stage, err := captureChild(parent, "publication", 0o700)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = stage.Close()
	}()
	if err = privateCaptureDir(stage, 0o700); err != nil {
		return nil, err
	}
	for _, f := range []*os.File{ch, stage, parent, root} {
		if err = f.Sync(); err != nil {
			return nil, err
		}
	}
	p, err := parent.Stat()
	if err != nil {
		return nil, err
	}
	s, err := stage.Stat()
	if err != nil {
		return nil, err
	}
	return &CaptureBoundary{
		filepath.Join(r.Dir, "capture", operation),
		fsutil.IdentityOf(p),
		fsutil.IdentityOf(s),
	}, nil
}

func (c *CaptureBoundary) Open() (*os.File, error) {
	f, err := OpenCaptureDir(c.Path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err == nil && fsutil.IdentityOf(st) != c.Parent {
		err = fmt.Errorf("%w: capture parent", ErrCaptureBoundaryChanged)
	}
	if err == nil {
		err = privateCaptureDir(f, 0o711)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func DelegateCapture(r hosttypes.Resource, dst string, uid, gid int) error {
	rel, err := filepath.Rel(filepath.Join(r.Dir, "capture"), dst)
	parts := strings.Split(rel, string(filepath.Separator))
	if err != nil || len(parts) != 2 || !ValidResourceID(parts[0], "op-") || parts[1] != "ch" {
		return fmt.Errorf("invalid capture destination")
	}
	parent, err := OpenCaptureDir(filepath.Dir(dst))
	if err != nil {
		return err
	}
	defer func() {
		_ = parent.Close()
	}()
	if err = privateCaptureDir(parent, 0o711); err != nil {
		return err
	}
	ch, err := captureChild(parent, "ch", 0o700)
	if err != nil {
		return err
	}
	defer func() {
		_ = ch.Close()
	}()
	if err = ch.Chown(uid, gid); err != nil {
		return err
	}
	if err = ch.Chmod(0o700); err != nil {
		return err
	}
	return ch.Sync()
}

// MaterializeReport records whether each CH capture artifact was cloned via
// kernel FICLONE reflink rather than falling back to sparse byte copy.
type MaterializeReport struct {
	Reflinked map[string]bool `json:"reflinked"`
}

// MemoryReflinked reports whether memory-ranges was materialized via FICLONE.
func (r MaterializeReport) MemoryReflinked() bool {
	return r.Reflinked["memory-ranges"]
}

// Materialize reads only the fixed CH topology and bounded regular file
// descriptors. Each destination is a fresh inode; an old writer fd cannot reach it.
func (c *CaptureBoundary) Materialize(memoryMiB int64) error {
	_, err := c.MaterializeWithReport(memoryMiB)
	return err
}

type captureArtifact struct {
	name string
	file *os.File
	size int64
}

func closeCaptureArtifacts(items []captureArtifact) {
	for _, item := range items {
		_ = item.file.Close()
	}
}

func openCaptureArtifacts(source *os.File, memoryMiB int64) ([]captureArtifact, error) {
	names, err := source.Readdirnames(4)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if len(names) != 3 {
		return nil, fmt.Errorf("unexpected capture artifact count")
	}
	limits := map[string]int64{
		"config.json":   16 << 20,
		"state.json":    64 << 20,
		"memory-ranges": memoryMiB << 20,
	}
	remaining := (memoryMiB << 20) + (80 << 20)
	opened := make([]captureArtifact, 0, len(names))
	for _, name := range names {
		limit, ok := limits[name]
		if !ok {
			closeCaptureArtifacts(opened)
			return nil, fmt.Errorf("unexpected capture artifact %q", name)
		}
		fd, x := unix.Openat(int(source.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if x != nil {
			closeCaptureArtifacts(opened)
			return nil, x
		}
		in := os.NewFile(uintptr(fd), name)
		st, x := in.Stat()
		if x != nil {
			_ = in.Close()
			closeCaptureArtifacts(opened)
			return nil, x
		}
		if !st.Mode().IsRegular() || st.Size() < 0 || st.Size() > limit || st.Size() > remaining {
			_ = in.Close()
			closeCaptureArtifacts(opened)
			return nil, fmt.Errorf("nonregular or oversized capture artifact %s", name)
		}
		remaining -= st.Size()
		opened = append(opened, captureArtifact{
			name: name,
			file: in,
			size: st.Size(),
		})
	}
	return opened, nil
}

func materializeArtifact(dest *os.File, item captureArtifact) (bool, error) {
	// A replay may replace only our private, unpublished destination entries.
	if x := unix.Unlinkat(int(dest.Fd()), item.name, 0); x != nil && !errors.Is(x, unix.ENOENT) {
		return false, x
	}
	outfd, x := unix.Openat(
		int(dest.Fd()),
		item.name,
		unix.O_CREAT|unix.O_EXCL|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC,
		0o600,
	)
	if x != nil {
		return false, x
	}
	out := os.NewFile(uintptr(outfd), item.name)
	reflinked := true
	if x = unix.IoctlFileClone(outfd, int(item.file.Fd())); x != nil {
		reflinked = false
		x = fsutil.CopySparseFD(out, item.file, item.size)
	}
	// Bound even a reflink raced by a writer extending the source inode.
	if x == nil {
		x = out.Truncate(item.size)
	}
	if x = errors.Join(x, out.Close()); x != nil {
		return false, x
	}
	return reflinked, nil
}

// MaterializeWithReport behaves like Materialize and additionally reports per-file
// FICLONE reflink hits so callers can observe silent fallback to sparse copying.
func (c *CaptureBoundary) MaterializeWithReport(memoryMiB int64) (MaterializeReport, error) {
	parent, err := c.Open()
	if err != nil {
		return MaterializeReport{}, err
	}
	defer func() {
		_ = parent.Close()
	}()
	stage, err := captureChild(parent, "publication", 0o700)
	if err != nil {
		return MaterializeReport{}, err
	}
	defer func() {
		_ = stage.Close()
	}()
	st, err := stage.Stat()
	if err != nil {
		return MaterializeReport{}, err
	}
	if fsutil.IdentityOf(st) != c.SnapshotDirIdentity {
		return MaterializeReport{}, fmt.Errorf("publication identity changed")
	}
	source, err := captureChild(parent, "ch", 0o700)
	if err != nil {
		return MaterializeReport{}, err
	}
	defer func() {
		_ = source.Close()
	}()
	opened, err := openCaptureArtifacts(source, memoryMiB)
	if err != nil {
		return MaterializeReport{}, err
	}
	defer closeCaptureArtifacts(opened)
	dest, err := captureChild(stage, "ch", 0o700)
	if err != nil {
		return MaterializeReport{}, err
	}
	defer func() {
		_ = dest.Close()
	}()
	report := MaterializeReport{
		Reflinked: make(map[string]bool, len(opened)),
	}
	for _, item := range opened {
		reflinked, x := materializeArtifact(dest, item)
		if x != nil {
			return MaterializeReport{}, x
		}
		report.Reflinked[item.name] = reflinked
	}
	return report, nil
}
