package ch

import (
	"context"
	"debug/elf"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/erofs"
)

// PreflightCheck reports the outcome of one host deployment check.
type PreflightCheck struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Preflight runs every host runtime qualification check without stopping on the
// first failure, using the same verification helpers enforced at VM launch.
func (b *CloudHypervisor) Preflight(ctx context.Context) []PreflightCheck {
	return []PreflightCheck{
		runPreflightCheck("hypervisor", b.checkHypervisor),
		runPreflightCheck("devices", func() (string, error) {
			if os.Geteuid() != 0 {
				return "", errors.New("root privileges required for namespace, cgroup, and dropped-UID device setup")
			}
			return b.checkDevices(ctx)
		}),
		runPreflightCheck("cgroup", b.checkCgroup),
		runPreflightCheck("network", func() (string, error) {
			if err := b.netManager().CheckHostPolicy(ctx); err != nil {
				return "", err
			}
			return "ip_forward=1 and inet sandbox_engine admission sets present", nil
		}),
		runPreflightCheck("image-tools", func() (string, error) {
			return b.checkImageTools(ctx)
		}),
	}
}

func runPreflightCheck(name string, fn func() (string, error)) PreflightCheck {
	detail, err := fn()
	if err != nil {
		return PreflightCheck{
			Name:  name,
			OK:    false,
			Error: err.Error(),
		}
	}
	return PreflightCheck{
		Name:   name,
		OK:     true,
		Detail: detail,
	}
}

func (b *CloudHypervisor) checkMkfsExt4() (string, error) {
	path, err := exec.LookPath("mkfs.ext4")
	if err != nil {
		return "", errors.New("required host tool missing: mkfs.ext4")
	}
	return path, nil
}

func (b *CloudHypervisor) checkHypervisor() (string, error) {
	var receipt buildReceipt
	if err := fsutil.ReadJSON(b.opts.BuildReceipt, &receipt); err != nil {
		return "", fmt.Errorf("pinned CH build receipt: %v", err)
	}
	if receipt.Commit != CloudHypervisorCommit || receipt.Features != cloudBuildFeatures {
		return "", errors.New("CH revision or build configuration is not pinned baseline")
	}
	if receipt.Version != "" && receipt.Version != CloudHypervisorVersion {
		return "", errors.New("CH release version is not pinned baseline")
	}
	hash, err := fsutil.DigestFile(b.opts.Binary)
	if err != nil || hash != receipt.SHA256 {
		return "", errors.New("CH binary digest does not match trusted build receipt")
	}
	f, err := elf.Open(b.opts.Binary)
	if err != nil {
		return "", err
	}
	hasInterp := false
	for _, prog := range f.Progs {
		if prog.Type == elf.PT_INTERP {
			hasInterp = true
			break
		}
	}
	libs, err := f.ImportedLibraries()
	err = errors.Join(err, f.Close())
	if err != nil || hasInterp || len(libs) != 0 {
		return "", errors.New("CH must be statically linked for the restricted root")
	}
	return fmt.Sprintf("%s version=%s commit=%s features=%s", b.opts.Binary, CloudHypervisorVersion, receipt.Commit[:12], receipt.Features), nil
}

func (b *CloudHypervisor) checkDevices(ctx context.Context) (string, error) {
	for _, dev := range []string{"/dev/kvm", "/dev/net/tun"} {
		fd, x := unix.Open(dev, unix.O_RDWR|unix.O_CLOEXEC, 0)
		if x != nil {
			return "", fmt.Errorf("required device %s: %v", dev, x)
		}
		if dev == "/dev/kvm" {
			version, x := unix.IoctlRetInt(
				fd,
				0xae00, /* KVM_GET_API_VERSION, linux/kvm.h */
			)
			if x != nil || version != 12 {
				_ = unix.Close(fd)
				return "", errors.New("KVM API unavailable")
			}
		}
		if err := unix.Close(fd); err != nil {
			return "", err
		}
	}
	if err := b.checkDeviceIdentity(ctx); err != nil {
		return "", err
	}
	fd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		return "", fmt.Errorf("pidfd unavailable: %v", err)
	}
	if err = unix.Close(fd); err != nil {
		return "", err
	}
	return fmt.Sprintf("KVM API 12, /dev/net/tun, pidfd verified for uid=%d gid=%d", b.opts.UID, b.opts.GID), nil
}

func (b *CloudHypervisor) checkCgroup() (string, error) {
	controllers, err := os.ReadFile(filepath.Join(b.opts.CgroupRoot, "cgroup.subtree_control"))
	if err != nil {
		return "", fmt.Errorf("delegated cgroup v2 root required: %v", err)
	}
	active := strings.TrimSpace(string(controllers))
	enabled := make(map[string]struct{})
	for _, token := range strings.Fields(active) {
		enabled[token] = struct{}{}
	}
	for _, need := range []string{"cpu", "memory", "io", "pids"} {
		if _, ok := enabled[need]; !ok {
			return "", fmt.Errorf("cgroup controller %s not enabled", need)
		}
	}
	if b.opts.IOMax == "" || strings.ContainsAny(b.opts.IOMax, "\n\r") {
		return "", errors.New("an explicit cgroup io.max device budget is required")
	}
	return fmt.Sprintf("root=%s controllers=%q io.max=%q", b.opts.CgroupRoot, active, b.opts.IOMax), nil
}

func (b *CloudHypervisor) checkImageTools(ctx context.Context) (string, error) {
	ext4Path, err := b.checkMkfsExt4()
	if err != nil {
		return "", err
	}
	tools, err := erofs.ImageTools(ctx)
	if err != nil {
		return "", err
	}
	parts := []string{
		"mkfs.ext4=" + ext4Path,
		"mkfs.erofs=" + firstLine(tools["mkfs.erofs"]),
		"fsck.erofs=" + firstLine(tools["fsck.erofs"]),
	}
	if umociPath, err := exec.LookPath("umoci"); err == nil {
		parts = append(parts, "umoci="+umociPath)
	} else {
		parts = append(parts, "umoci=absent(optional; required only for merged-oci-erofs-v1)")
	}
	return strings.Join(parts, "; "), nil
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return line
}
