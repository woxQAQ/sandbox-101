package runtime

import (
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Keep the executable and receipt in lockstep with deploy/host.
const (
	chVersion  = "v55.0"
	chRevision = "96bd3afd6d618102dcd4ca4782276468bb62f3ab"
)

type buildReceipt struct {
	Version  string
	Commit   string
	SHA256   string
	Features string
}

func (m *CloudHypervisorManager) build() (buildReceipt, error) {
	var b buildReceipt
	data, err := os.ReadFile(m.cfg.BuildReceiptPath)
	if err != nil {
		return b, err
	}
	if err := json.Unmarshal(data, &b); err != nil {
		return b, err
	}
	if b.Version != chVersion || b.Commit != chRevision || b.Features != "kvm,io_uring,seccomp" {
		return b, errors.New("unqualified Cloud Hypervisor release")
	}
	f, err := openInstanceFile(unix.AT_FDCWD, m.cfg.CloudHypervisorBinary, unix.O_RDONLY|unix.O_NONBLOCK)
	if err != nil {
		return b, err
	}
	defer func() {
		_ = f.Close()
	}()
	info, err := f.Stat()
	if err != nil {
		return b, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o001 == 0 || info.Mode().Perm()&0o022 != 0 {
		return b, errors.New("unsafe VMM binary mode")
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return b, err
	}
	if fmt.Sprintf("sha256:%x", hash.Sum(nil)) != b.SHA256 {
		return b, errors.New("VMM build digest mismatch")
	}
	binary, err := elf.NewFile(f)
	if err != nil {
		return b, err
	}
	for _, p := range binary.Progs {
		if p.Type == elf.PT_INTERP {
			return b, errors.New("VMM requires a dynamic interpreter")
		}
	}
	libs, err := binary.ImportedLibraries()
	if err != nil || len(libs) != 0 {
		return b, errors.New("VMM requires dynamic libraries")
	}
	return b, nil
}

func (m *CloudHypervisorManager) ValidateHost(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := m.build(); err != nil {
		return err
	}
	if os.Geteuid() != 0 {
		return errors.New("VMM isolation requires a privileged daemon")
	}
	fd, err := unix.Open("/dev/kvm", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open /dev/kvm: %w", err)
	}
	defer func() {
		_ = unix.Close(fd)
	}()
	version, err := unix.IoctlRetInt(fd, 0xae00) // KVM_GET_API_VERSION
	if err != nil || version != 12 {
		return errors.New("KVM API 12 required")
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fmt.Errorf("stat /dev/kvm: %w", err)
	}
	access := st.Mode
	switch {
	case st.Uid == m.cfg.VMMUID:
		access >>= 6
	case st.Gid == m.cfg.VMMGID:
		access >>= 3
	}
	accessible := access&6 == 6
	if !accessible {
		return errors.New("VMM identity requires KVM access")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(m.cfg.CgroupRoot, &fs); err != nil {
		return fmt.Errorf("statfs cgroup root: %w", err)
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("cgroup v2 required")
	}
	ctrl, err := os.ReadFile(filepath.Join(m.cfg.CgroupRoot, "cgroup.subtree_control"))
	if err != nil {
		return err
	}
	for _, name := range []string{"cpu", "memory", "pids", "io"} {
		if name == "io" && m.cfg.IOMax == "" {
			continue
		}
		if !slices.Contains(strings.Fields(string(ctrl)), name) {
			return fmt.Errorf("cgroup controller %s not delegated", name)
		}
	}
	if err := unix.Access(m.cfg.CgroupRoot, unix.W_OK|unix.X_OK); err != nil {
		return fmt.Errorf("access cgroup root: %w", err)
	}
	return ctx.Err()
}

func (m *CloudHypervisorManager) CompatFingerprint() (string, error) {
	build, err := m.build()
	if err != nil {
		return "", err
	}
	kernel, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return "", err
	}
	cpu, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "", err
	}
	digest := sha256.New()
	_, _ = fmt.Fprintln(digest, build, runtime.GOARCH, string(kernel), os.Getpagesize(), m.cfg.ConsoleMode)
	// Only include CPU identity and capabilities. Frequency, load, and the
	// number of online CPUs may change between capture and restore.
	seen := make(map[string]bool)
	for line := range strings.Lines(string(cpu)) {
		key, _, _ := strings.Cut(line, ":")
		switch strings.TrimSpace(key) {
		case "vendor_id", "cpu family", "model", "stepping", "microcode", "flags", "Features", "CPU implementer", "CPU part", "CPU revision":
			if !seen[line] {
				_, _ = fmt.Fprint(digest, line)
				seen[line] = true
			}
		}
	}
	if len(seen) == 0 {
		return "", errors.New("CPU identity unavailable")
	}
	return fmt.Sprintf("sha256:%x", digest.Sum(nil)), nil
}

func readBootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(b))
	if id == "" {
		return "", errors.New("empty host boot id")
	}
	return id, nil
}

func processStart(pid int) (uint64, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	stat := string(data)
	end := strings.LastIndexByte(stat, ')')
	fields := strings.Fields(stat[end+1:])
	if end < 0 || len(fields) < 20 || fields[0] == "Z" || fields[0] == "X" {
		return 0, errors.New("missing live process identity")
	}
	// The comm field (2) may contain whitespace and closing parentheses.
	return strconv.ParseUint(fields[19], 10, 64)
}
