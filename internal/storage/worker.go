package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/types"
)

// The production binary is pure Go. With cgo (including race builds) Go
// cannot enumerate foreign threads. Keep parsing on the locked worker thread.
func restrictThreads(trap, a, b, c uintptr) error {
	_, _, errno := syscall.AllThreadsSyscall(trap, a, b, c)
	if errno == unix.ENOTSUP {
		_, _, errno = unix.Syscall(trap, a, b, c)
	}
	if errno != 0 {
		return errno
	}
	return nil
}

func allowTree(rules uintptr, fd int32, access uint64) error {
	rule := unix.LandlockPathBeneathAttr{
		Parent_fd:      fd,
		Allowed_access: access,
	}
	_, _, errno := unix.Syscall6(unix.SYS_LANDLOCK_ADD_RULE, rules, unix.LANDLOCK_RULE_PATH_BENEATH, uintptr(unsafe.Pointer(&rule)), 0, 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

func confine(kind unpackInputKind) error {
	if os.Geteuid() == 0 || os.Getegid() == 0 {
		return errors.New("privileged unpack worker")
	}
	if err := unix.Fchdir(3); err != nil {
		return err
	}
	if err := restrictThreads(unix.SYS_PRCTL, unix.PR_SET_NO_NEW_PRIVS, 1, 0); err != nil {
		return err
	}
	// Landlock ABI 3 covers all filesystem operations through TRUNCATE. No
	// execution, device creation, cross-directory links or host writes are needed.
	handled := uint64(unix.LANDLOCK_ACCESS_FS_TRUNCATE<<1) - 1
	rules, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, uintptr(unsafe.Pointer(&handled)), unsafe.Sizeof(handled), 0)
	if errno != 0 {
		return errno
	}
	defer func() {
		_ = unix.Close(int(rules))
	}()
	const read = unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_READ_DIR
	const write = unix.LANDLOCK_ACCESS_FS_WRITE_FILE | unix.LANDLOCK_ACCESS_FS_MAKE_REG | unix.LANDLOCK_ACCESS_FS_REMOVE_FILE | unix.LANDLOCK_ACCESS_FS_TRUNCATE
	if err := allowTree(rules, 3, read|write); err != nil {
		return err
	}
	if kind == unpackInputDir {
		if err := allowTree(rules, 4, read); err != nil {
			return err
		}
	}
	return restrictThreads(unix.SYS_LANDLOCK_RESTRICT_SELF, rules, 0, 0)
}

type unpackSource struct {
	SourcePath      string
	TargetArch      string
	ExpectedDigest  string
	PreseededLayers []string
	staged          bool
}

func openLocalSource(path string, requireDir bool) (*os.File, unpackInputKind, error) {
	source, err := os.OpenFile(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, "", types.NewError(types.ErrCodeInvalidInput, "import.source", "", err)
	}
	info, err := source.Stat()
	if err != nil {
		_ = source.Close()
		return nil, "", types.NewError(types.ErrCodeInvalidInput, "import.source", "", err)
	}
	if info.IsDir() {
		return source, unpackInputDir, nil
	}
	if !requireDir && info.Mode().IsRegular() {
		return source, unpackInputArchive, nil
	}
	_ = source.Close()
	return nil, "", types.NewError(types.ErrCodeInvalidInput, "import.source", "", nil)
}

func (c UnpackConfig) run(ctx context.Context, src unpackSource, dir string) (out unpackResponse, runErr error) {
	source, kind, err := openLocalSource(src.SourcePath, src.staged)
	if err != nil {
		return out, err
	}
	defer func(f *os.File) {
		_ = f.Close()
	}(source)
	input := unpackRequest{
		Kind:               kind,
		TargetArch:         src.TargetArch,
		ExpectedDigest:     src.ExpectedDigest,
		PreseededLayers:    src.PreseededLayers,
		MaxEntries:         c.MaxEntries,
		MaxArchiveBytes:    c.MaxArchiveBytes,
		MaxExtractedBytes:  c.MaxExtractedBytes,
		MaxZstdWindowBytes: c.MaxZstdWindowBytes,
	}
	if err := input.validate(); err != nil {
		return out, err
	}
	scratch, err := os.Open(dir)
	if err != nil {
		return out, err
	}
	defer func() {
		_ = scratch.Close()
	}()
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	if kind == unpackInputDir && !src.staged && c.UID != nil {
		copyDir, err := os.MkdirTemp(filepath.Dir(dir), "input-")
		if err != nil {
			return out, err
		}
		defer func() {
			runErr = errors.Join(runErr, removeTree(copyDir))
		}()
		if err := c.copyLayout(ctx, source, copyDir); err != nil {
			return out, err
		}
		copyFD, err := os.Open(copyDir)
		if err != nil {
			return out, err
		}
		defer func() {
			_ = copyFD.Close()
		}()
		source = copyFD
	}
	cmd := c.command(ctx, scratch, source)
	if c.UID != nil {
		if err := scratch.Chown(int(*c.UID), int(*c.GID)); err != nil {
			return out, err
		}
		defer func() {
			// Reclaim the directory before inspecting or promoting its files.
			runErr = errors.Join(runErr, scratch.Chown(os.Geteuid(), os.Getegid()), scratch.Chmod(0o700))
		}()
	}
	return invokeWorker(ctx, cmd, input, cancel)
}

func (c UnpackConfig) command(ctx context.Context, scratch, source *os.File) *exec.Cmd {
	cmd := exec.CommandContext(ctx, c.BinaryPath, UnpackWorkerFlag)
	cmd.Env = []string{
		"TZ=UTC",
		"GOMAXPROCS=2",
		"TMPDIR=.",
		"GORACE=atexit_sleep_ms=0",
		"GOMEMLIMIT=512MiB",
	}
	cmd.ExtraFiles = []*os.File{scratch, source}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Pdeathsig: syscall.SIGKILL,
	}
	if c.UID != nil {
		// Landlock confines files. Drop host networking before parsing the image.
		cmd.SysProcAttr.Cloneflags = unix.CLONE_NEWNET
		cmd.SysProcAttr.Credential = &syscall.Credential{
			Uid: *c.UID,
			Gid: *c.GID,
		}
	}
	return cmd
}

func invokeWorker(ctx context.Context, cmd *exec.Cmd, input unpackRequest, cancel context.CancelFunc) (unpackResponse, error) {
	var out unpackResponse
	data, err := json.Marshal(input)
	if err != nil {
		return out, err
	}
	cmd.Stdin = bytes.NewReader(data)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return out, err
	}
	if err := cmd.Start(); err != nil {
		return out, err
	}
	response, err := io.ReadAll(io.LimitReader(stdout, metadataLimit+1))
	if err != nil || len(response) > metadataLimit {
		cancel()
	}
	if wait := cmd.Wait(); wait != nil {
		return out, errors.Join(ctx.Err(), wait)
	}
	if err != nil || len(response) > metadataLimit {
		return out, errors.New("invalid unpack response size")
	}
	if err := json.Unmarshal(response, &out); err != nil {
		return out, err
	}
	if out.Error != nil {
		if out.Error.Code == types.ErrCodeIncompatible {
			return unpackResponse{}, types.NewError(types.ErrCodeIncompatible, "storage.import", "incompatible platform", nil)
		}
		return unpackResponse{}, types.NewError(types.ErrCodeInvalidInput, "storage.import", "invalid OCI image", nil)
	}
	return out, nil
}
