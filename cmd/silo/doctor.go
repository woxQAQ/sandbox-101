package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/cli"
	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/ch"
	"github.com/woxQAQ/silo/internal/host/storage"
)

const (
	fsMagicNFS  int64 = 0x6969
	fsMagicCIFS int64 = 0xff534d42
	fsMagicSMB2 int64 = 0xfe534d42
)

type doctorReport struct {
	OK     bool                `json:"ok"`
	Checks []ch.PreflightCheck `json:"checks"`
}

func newDoctorCommand() *cli.Command {
	return &cli.Command{
		Use:     "doctor",
		Summary: "Run host preflight, storage, and offline state checks",
		Flags:   registerHostVMMFlags,
		Args:    cli.NoArgs,
		Run: func(ctx context.Context, cmd *cli.Command, _ []string) error {
			var cfg DoctorConfig
			if err := loadDaemonConfig(cmd, &cfg); err != nil {
				return err
			}
			if err := validateCommon(cfg.CommonConfig); err != nil {
				return err
			}
			if err := validateHostVMM(cfg.HostVMMConfig); err != nil {
				return err
			}
			if err := configureLogging(cmd.Stderr(), cfg.LogLevel, cfg.LogFormat); err != nil {
				return err
			}
			report := runDoctor(ctx, cfg)
			if err := writeJSON(cmd.Stdout(), report); err != nil {
				return err
			}
			if !report.OK {
				return errors.New("doctor checks failed")
			}
			return nil
		},
	}
}

func runDoctor(ctx context.Context, cfg DoctorConfig) doctorReport {
	backend := ch.NewCloudHypervisor(ch.CloudHypervisorOptions{
		Binary:       cfg.CloudHypervisor,
		BuildReceipt: cfg.BuildReceipt,
		CgroupRoot:   cfg.CgroupRoot,
		UID:          uint32(cfg.VMMUID),
		GID:          uint32(cfg.VMMGID),
		IOMax:        cfg.IOMax,
	})
	defer func() {
		_ = backend.Close()
	}()
	checks := backend.Preflight(ctx)
	checks = append(checks,
		checkDoctorItem("storage", func() (string, error) {
			return checkStorage(cfg.StateDir, cfg.DataDir)
		}),
		checkDoctorItem("state", func() (string, error) {
			return checkState(ctx, cfg.StateDir, cfg.DataDir)
		}),
	)
	allOK := true
	for _, c := range checks {
		if !c.OK {
			allOK = false
			break
		}
	}
	return doctorReport{
		OK:     allOK,
		Checks: checks,
	}
}

func checkDoctorItem(name string, fn func() (string, error)) ch.PreflightCheck {
	detail, err := fn()
	if err != nil {
		return ch.PreflightCheck{
			Name:  name,
			OK:    false,
			Error: err.Error(),
		}
	}
	return ch.PreflightCheck{
		Name:   name,
		OK:     true,
		Detail: detail,
	}
}

func checkPrivateLocalDir(dir, label string) (string, string, int64, error) {
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return "", "", 0, err
	}
	probeDir := absDir
	info, err := os.Stat(absDir)
	switch {
	case err == nil:
		if !info.IsDir() {
			return "", "", 0, fmt.Errorf("%s path %s is not a directory", label, absDir)
		}
		st := info.Sys().(*syscall.Stat_t)
		if info.Mode().Perm() != 0o700 || st.Uid != uint32(os.Geteuid()) {
			return "", "", 0, fmt.Errorf("%s directory %s must be owned by current user with mode 0700 (got uid=%d mode=%#o)", label, absDir, st.Uid, info.Mode().Perm())
		}
	case errors.Is(err, os.ErrNotExist):
		probeDir = nearestExistingDir(absDir)
		if probeDir == "" {
			return "", "", 0, fmt.Errorf("no existing parent directory for %s", absDir)
		}
	default:
		return "", "", 0, err
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(probeDir, &fs); err != nil {
		return "", "", 0, fmt.Errorf("statfs %s: %w", probeDir, err)
	}
	switch int64(fs.Type) {
	case fsMagicNFS, fsMagicCIFS, fsMagicSMB2:
		return "", "", 0, fmt.Errorf("%s directory %s resides on network filesystem (type=%#x) incompatible with SQLite WAL", label, probeDir, fs.Type)
	}
	return absDir, probeDir, int64(fs.Type), nil
}

func checkStorage(stateDir, dataDir string) (string, error) {
	absState, stateProbe, fsType, err := checkPrivateLocalDir(stateDir, "state")
	if err != nil {
		return "", err
	}
	absDir, probeDir := absState, stateProbe
	if dataDir != stateDir {
		absDir, probeDir, fsType, err = checkPrivateLocalDir(dataDir, "data")
		if err != nil {
			return "", err
		}
	}
	if err := probeCOWMapping(probeDir); err != nil {
		return "", fmt.Errorf("COW mapping verification in %s failed: %w", probeDir, err)
	}
	vmsDir, err := existingSubdirOrFallback(filepath.Join(absDir, "vms"), probeDir)
	if err != nil {
		return "", err
	}
	snapsDir, err := existingSubdirOrFallback(filepath.Join(absDir, "snapshots"), probeDir)
	if err != nil {
		return "", err
	}
	if err := verifySameFilesystem(probeDir, vmsDir, snapsDir); err != nil {
		return "", fmt.Errorf("VM and snapshot layout verification failed: %w", err)
	}
	reflinkStatus, err := fsutil.ProbeReflink(snapsDir, vmsDir)
	if err != nil {
		return "", fmt.Errorf("reflink probe between %s and %s failed: %w", snapsDir, vmsDir, err)
	}
	if reflinkStatus == fsutil.ReflinkCrossDevice {
		return "", fmt.Errorf("vms (%s) and snapshots (%s) cannot share reflinks across filesystems", vmsDir, snapsDir)
	}
	reflinkDetail := string(reflinkStatus)
	if reflinkStatus == fsutil.ReflinkUnsupported {
		reflinkDetail = "unsupported(degraded: snapshots fall back to sparse copy; XFS reflink=1 or Btrfs recommended)"
	}
	return fmt.Sprintf("path=%s fs_type=%#x cow_maps=verified layout=same-fs reflink=%s", probeDir, fsType, reflinkDetail), nil
}

func existingSubdirOrFallback(path, fallback string) (string, error) {
	info, err := os.Lstat(path)
	switch {
	case err == nil:
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("state subdirectory %s must not be a symlink", path)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("state subdirectory %s is not a directory", path)
		}
		return path, nil
	case errors.Is(err, os.ErrNotExist):
		return fallback, nil
	default:
		return "", err
	}
}

// verifySameFilesystem checks that state, vms, and snapshots reside on the same
// device. Symlinked vms/ and snapshots/ subdirs are already rejected via Lstat
// in existingSubdirOrFallback, so all three paths use Stat here to stay
// consistent when stateDir itself is a cross-filesystem symlink and subdirs
// fall back to probeDir.
func verifySameFilesystem(probeDir, vmsDir, snapsDir string) error {
	probeInfo, err := os.Stat(probeDir)
	if err != nil {
		return err
	}
	probeDev := probeInfo.Sys().(*syscall.Stat_t).Dev
	for _, dir := range []string{vmsDir, snapsDir} {
		info, err := os.Stat(dir)
		if err != nil {
			return err
		}
		if dev := info.Sys().(*syscall.Stat_t).Dev; dev != probeDev {
			return fmt.Errorf("data (%s, dev=%d) and %s (dev=%d) must reside on the same filesystem or subvolume", probeDir, probeDev, dir, dev)
		}
	}
	if err := fsutil.ProbeHardlink(snapsDir, vmsDir); err != nil {
		return fmt.Errorf("hardlink probe between %s and %s failed: %w", snapsDir, vmsDir, err)
	}
	return nil
}

func nearestExistingDir(path string) string {
	for cur := filepath.Dir(path); ; cur = filepath.Dir(cur) {
		if info, err := os.Stat(cur); err == nil && info.IsDir() {
			return cur
		}
		if cur == filepath.Dir(cur) {
			return ""
		}
	}
}

func probeCOWMapping(dir string) error {
	pageSize := os.Getpagesize()
	f, err := os.CreateTemp(dir, ".silo-doctor-cow-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer func() {
		_ = f.Close()
		_ = os.Remove(name)
	}()
	if err := f.Truncate(int64(pageSize)); err != nil {
		return err
	}
	backing, err := storage.ResolveCOWBackingFile(f)
	if err != nil {
		return err
	}
	mapped, err := unix.Mmap(int(f.Fd()), 0, pageSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE)
	if err != nil {
		return err
	}
	defer func() {
		_ = unix.Munmap(mapped)
	}()
	return storage.VerifyCOWProcessMappings(os.Getpid(), backing)
}

func checkState(ctx context.Context, stateDir, dataDir string) (string, error) {
	entries, err := os.ReadDir(stateDir)
	if errors.Is(err, os.ErrNotExist) || (err == nil && len(entries) == 0) {
		return "uninitialized (run with --init before first serve)", nil
	}
	if err != nil {
		return "", err
	}
	verified, unreferenced, err := application.InspectStateReport(ctx, stateDir, dataDir)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("initialized SQLite store verified (snapshots_verified=%d snapshots_unreferenced=%d)", verified, unreferenced), nil
}
