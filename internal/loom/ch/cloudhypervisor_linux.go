//go:build linux

// Package ch implements the Cloud Hypervisor host backend: preflight
// qualification, isolated namespace/cgroup launcher, typed VMM REST client,
// COW snapshot verification, and delegation to loom/net, loom/erofs, and loom/guest.
package ch

import (
	"context"
	"debug/elf"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	loomnet "github.com/woxQAQ/haven/internal/loom/net"
	"github.com/woxQAQ/haven/internal/loom/storage"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
)

// This exact upstream tree includes CopyOnWrite restore and reflink/pagemap
// snapshot reuse. Upgrades require a new build receipt and compatibility ID.
const (
	CloudHypervisorCommit = "a02b114bd42c65b73033231a27bd23f3c487fc4c"
	cloudBuildFeatures    = "kvm,io_uring,seccomp"
)

// HostPolicy aliases loomnet.HostPolicy so callers assembling the CH backend do
// not need an extra import just for the qualification receipt structure.
type HostPolicy = loomnet.HostPolicy

// CgroupLimitsOptions configures per-VM cgroup v2 resource ceilings.
// Nonpositive values fall back to production defaults.
type CgroupLimitsOptions struct {
	MemoryOverheadMiB int64
	PidsMax           int
	CPUBurstUs        int
	CPUWeight         int
}

func (c CgroupLimitsOptions) normalized() CgroupLimitsOptions {
	if c.MemoryOverheadMiB <= 0 {
		c.MemoryOverheadMiB = 128
	}
	if c.PidsMax <= 0 {
		c.PidsMax = 256
	}
	if c.CPUBurstUs <= 0 {
		c.CPUBurstUs = 25000
	}
	if c.CPUWeight <= 0 {
		c.CPUWeight = 100
	}
	return c
}

type CloudHypervisorOptions struct {
	Binary       string
	BuildReceipt string
	CgroupRoot   string
	HostPolicy   string
	UID          uint32
	GID          uint32
	IOMax        string
	// ConsoleMode controls the guest virtio console mode ("Null" default to prevent
	// unbounded guest writes to console.log, or "Tty" to capture guest boot output).
	ConsoleMode string
	// GuestDNS sets the IPv4 resolver passed on the guest kernel cmdline ("1.1.1.1" default).
	GuestDNS string
	// GracefulShutdownTimeout bounds how long Stop waits after PUT /api/v1/vm.shutdown
	// before falling back to pidfd SIGKILL. Zero defaults to 2s; negative disables graceful shutdown.
	GracefulShutdownTimeout time.Duration
	// CgroupLimits overrides default per-VM cgroup v2 ceilings when set.
	CgroupLimits CgroupLimitsOptions
	// DiskRateLimiter overrides default virtio-blk rate limits when set.
	DiskRateLimiter DiskRateLimiterOptions
}

type BuildReceipt struct {
	Commit   string `json:"commit"`
	SHA256   string `json:"sha256"`
	Features string `json:"features"`
}

type fileStamp struct {
	dev   uint64
	ino   uint64
	size  int64
	mtime int64
}

type hostPreflightStamp struct {
	binary      fileStamp
	receipt     fileStamp
	hostPolicy  fileStamp
	cgroupCtrl  string
	ipForwardOK bool
}

type CloudHypervisor struct {
	opts           CloudHypervisorOptions
	net            loomnet.Manager
	preflightMu    sync.Mutex
	preflightValid bool
	preflightStamp hostPreflightStamp
}

var (
	_ loomtypes.Backend              = (*CloudHypervisor)(nil)
	_ loomtypes.NetworkPolicyBackend = (*CloudHypervisor)(nil)
)

func NewCloudHypervisor(opts CloudHypervisorOptions) *CloudHypervisor {
	if opts.Binary == "" {
		opts.Binary = "/usr/local/libexec/sandbox/cloud-hypervisor"
	}
	if opts.BuildReceipt == "" {
		opts.BuildReceipt = opts.Binary + ".json"
	}
	if opts.CgroupRoot == "" {
		opts.CgroupRoot = "/sys/fs/cgroup/sandbox-engine"
	}
	if opts.UID == 0 {
		opts.UID = 65534
	}
	if opts.GID == 0 {
		opts.GID = 65534
	}
	if opts.ConsoleMode == "" {
		opts.ConsoleMode = "Null"
	}
	if opts.GuestDNS == "" {
		opts.GuestDNS = "1.1.1.1"
	}
	if opts.GracefulShutdownTimeout == 0 {
		opts.GracefulShutdownTimeout = 2 * time.Second
	}
	opts.CgroupLimits = opts.CgroupLimits.normalized()
	return &CloudHypervisor{
		opts: opts,
		net: loomnet.Manager{
			HostPolicyPath: opts.HostPolicy,
			UID:            opts.UID,
		},
	}
}

func (b *CloudHypervisor) Close() error {
	return nil
}

func (b *CloudHypervisor) Compatibility() string {
	var r BuildReceipt
	if storage.ReadJSON(b.opts.BuildReceipt, &r) != nil {
		return "cloud-hypervisor/" + CloudHypervisorCommit + "/unverified"
	}
	return "cloud-hypervisor/" + CloudHypervisorCommit + "/" + r.SHA256 + "/" + cloudBuildFeatures + "/layout-v2"
}

func (b *CloudHypervisor) client(r loomtypes.Resource) Client {
	return Client{
		SocketPath: filepath.Join(r.RunDir, "io", "api.sock"),
		Timeout:    2 * time.Minute,
	}
}

func (b *CloudHypervisor) netManager() loomnet.Manager {
	if b.net.HostPolicyPath == "" && b.opts.HostPolicy != "" {
		return loomnet.Manager{
			HostPolicyPath: b.opts.HostPolicy,
			UID:            b.opts.UID,
		}
	}
	return b.net
}

func (b *CloudHypervisor) SetNetworkEnabled(ctx context.Context, r loomtypes.Resource, enable bool) error {
	return b.netManager().SetEnabled(ctx, r, enable)
}

func (b *CloudHypervisor) InstallNetworkPolicy(ctx context.Context, r loomtypes.Resource, p *loomtypes.NetworkPolicy) error {
	return b.netManager().InstallPolicy(ctx, r, p)
}

func (b *CloudHypervisor) VerifyNetworkPolicy(ctx context.Context, r loomtypes.Resource, p *loomtypes.NetworkPolicy) error {
	return b.netManager().VerifyPolicy(ctx, r, p)
}

func statStamp(path string) (fileStamp, error) {
	info, err := os.Stat(path)
	if err != nil {
		return fileStamp{}, err
	}
	st := info.Sys().(*syscall.Stat_t)
	return fileStamp{
		dev:   uint64(st.Dev),
		ino:   st.Ino,
		size:  info.Size(),
		mtime: info.ModTime().UnixNano(),
	}, nil
}

func (b *CloudHypervisor) currentPreflightStamp() (hostPreflightStamp, error) {
	bin, err := statStamp(b.opts.Binary)
	if err != nil {
		return hostPreflightStamp{}, err
	}
	rcpt, err := statStamp(b.opts.BuildReceipt)
	if err != nil {
		return hostPreflightStamp{}, err
	}
	pol, err := statStamp(b.opts.HostPolicy)
	if err != nil {
		return hostPreflightStamp{}, err
	}
	controllers, err := os.ReadFile(filepath.Join(b.opts.CgroupRoot, "cgroup.subtree_control"))
	if err != nil {
		return hostPreflightStamp{}, err
	}
	forwarding, err := os.ReadFile("/proc/sys/net/ipv4/ip_forward")
	if err != nil {
		return hostPreflightStamp{}, err
	}
	return hostPreflightStamp{
		binary:      bin,
		receipt:     rcpt,
		hostPolicy:  pol,
		cgroupCtrl:  strings.TrimSpace(string(controllers)),
		ipForwardOK: strings.TrimSpace(string(forwarding)) == "1",
	}, nil
}

func (b *CloudHypervisor) ValidateHostConfig(ctx context.Context, c loomtypes.Config) error {
	if err := loomtypes.CheckConfig(&c); err != nil {
		return err
	}
	if b.opts.ConsoleMode != "" && b.opts.ConsoleMode != "Null" && b.opts.ConsoleMode != "Off" && b.opts.ConsoleMode != "Tty" {
		return fmt.Errorf("unsupported console mode %q", b.opts.ConsoleMode)
	}
	if b.opts.GuestDNS != "" {
		addr, err := netip.ParseAddr(b.opts.GuestDNS)
		if err != nil || !addr.Is4() {
			return fmt.Errorf("guest DNS must be an IPv4 address: %q", b.opts.GuestDNS)
		}
	}
	if os.Geteuid() != 0 {
		return errors.New("real backend requires root for namespace/cgroup setup")
	}
	// Fast path: reuse verified host qualification when binary, receipts, cgroup
	// controllers, and IPv4 forwarding state are unchanged since last verification.
	b.preflightMu.Lock()
	if b.preflightValid {
		stamp, err := b.currentPreflightStamp()
		if err == nil && stamp == b.preflightStamp {
			b.preflightMu.Unlock()
			return nil
		}
	}
	b.preflightMu.Unlock()

	if err := b.validateHostEnvironment(ctx); err != nil {
		return err
	}
	if stamp, err := b.currentPreflightStamp(); err == nil {
		b.preflightMu.Lock()
		b.preflightStamp = stamp
		b.preflightValid = true
		b.preflightMu.Unlock()
	}
	return nil
}

func (b *CloudHypervisor) validateHostEnvironment(ctx context.Context) error {
	if _, err := exec.LookPath("mkfs.ext4"); err != nil {
		return errors.New("required host tool missing: mkfs.ext4")
	}
	var receipt BuildReceipt
	if err := storage.ReadJSON(b.opts.BuildReceipt, &receipt); err != nil {
		return fmt.Errorf("pinned CH build receipt: %v", err)
	}
	if receipt.Commit != CloudHypervisorCommit || receipt.Features != cloudBuildFeatures {
		return errors.New("CH revision or build configuration is not pinned baseline")
	}
	hash, err := storage.DigestFile(b.opts.Binary)
	if err != nil || hash != receipt.SHA256 {
		return errors.New("CH binary digest does not match trusted build receipt")
	}
	f, err := elf.Open(b.opts.Binary)
	if err != nil {
		return err
	}
	libs, err := f.ImportedLibraries()
	err = errors.Join(err, f.Close())
	if err != nil || len(libs) != 0 {
		return errors.New("CH must be statically linked for the restricted root")
	}
	for _, dev := range []string{
		"/dev/kvm",
		"/dev/net/tun",
	} {
		fd, x := unix.Open(dev, unix.O_RDWR|unix.O_CLOEXEC, 0)
		if x != nil {
			return fmt.Errorf("required device %s: %v", dev, x)
		}
		if dev == "/dev/kvm" {
			version, x := unix.IoctlRetInt(
				fd,
				0xae00, /* KVM_GET_API_VERSION, linux/kvm.h */
			)
			if x != nil || version != 12 {
				_ = unix.Close(fd)
				return errors.New("KVM API unavailable")
			}
		}
		if err := unix.Close(fd); err != nil {
			return err
		}
	}
	if err := b.checkDeviceIdentity(ctx); err != nil {
		return err
	}
	fd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		return fmt.Errorf("pidfd unavailable: %v", err)
	}
	if err = unix.Close(fd); err != nil {
		return err
	}
	controllers, err := os.ReadFile(filepath.Join(b.opts.CgroupRoot, "cgroup.subtree_control"))
	if err != nil {
		return fmt.Errorf("delegated cgroup v2 root required: %v", err)
	}
	for _, need := range []string{
		"cpu",
		"memory",
		"io",
		"pids",
	} {
		if !strings.Contains(string(controllers), need) {
			return fmt.Errorf("cgroup controller %s not enabled", need)
		}
	}
	if b.opts.IOMax == "" || strings.ContainsAny(b.opts.IOMax, "\n\r") {
		return errors.New("an explicit cgroup io.max device budget is required")
	}
	return b.netManager().CheckHostPolicy(ctx)
}

func (b *CloudHypervisor) guestDNS() string {
	if b.opts.GuestDNS == "" {
		return "1.1.1.1"
	}
	return b.opts.GuestDNS
}

func (b *CloudHypervisor) consoleMode() string {
	if b.opts.ConsoleMode == "" {
		return "Null"
	}
	return b.opts.ConsoleMode
}
