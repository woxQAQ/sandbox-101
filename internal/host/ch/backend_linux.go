// Package ch implements the Cloud Hypervisor host backend: preflight
// qualification, isolated namespace/cgroup launcher, typed VMM REST client,
// COW snapshot verification, and delegation to host/net, host/erofs, and host/guest.
package ch

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/woxQAQ/silo/internal/fsutil"
	hostnet "github.com/woxQAQ/silo/internal/host/net"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

// This exact upstream release includes CopyOnWrite restore and reflink/pagemap
// snapshot reuse. Upgrades require updating the pinned release metadata,
// build receipt, and compatibility ID.
const (
	CloudHypervisorVersion = "v55.0"
	CloudHypervisorCommit  = "96bd3afd6d618102dcd4ca4782276468bb62f3ab"
	cloudBuildFeatures     = "kvm,io_uring,seccomp"
)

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

type buildReceipt struct {
	Version  string `json:"version,omitempty"`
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
	cgroupCtrl  string
	ipForwardOK bool
}

type CloudHypervisor struct {
	opts           CloudHypervisorOptions
	net            hostnet.Manager
	preflightMu    sync.Mutex
	preflightValid bool
	preflightStamp hostPreflightStamp
}

var (
	_ hosttypes.Backend              = (*CloudHypervisor)(nil)
	_ hosttypes.NetworkPolicyBackend = (*CloudHypervisor)(nil)
)

func NewCloudHypervisor(opts CloudHypervisorOptions) *CloudHypervisor {
	if opts.Binary == "" {
		opts.Binary = "/usr/local/libexec/silo/cloud-hypervisor"
	}
	if opts.BuildReceipt == "" {
		opts.BuildReceipt = opts.Binary + ".json"
	}
	if opts.CgroupRoot == "" {
		opts.CgroupRoot = "/sys/fs/cgroup/silo"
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
		net: hostnet.Manager{
			UID: opts.UID,
		},
	}
}

func (b *CloudHypervisor) Close() error {
	return nil
}

func (b *CloudHypervisor) Compatibility() string {
	var r buildReceipt
	if fsutil.ReadJSON(b.opts.BuildReceipt, &r) != nil {
		return "cloud-hypervisor/" + CloudHypervisorCommit + "/unverified"
	}
	return "cloud-hypervisor/" + CloudHypervisorCommit + "/" + r.SHA256 + "/" + cloudBuildFeatures + "/layout-v2"
}

func (b *CloudHypervisor) client(r hosttypes.Resource) chClient {
	return chClient{
		SocketPath: filepath.Join(r.RunDir, "io", "api.sock"),
		Timeout:    2 * time.Minute,
	}
}

func (b *CloudHypervisor) netManager() hostnet.Manager {
	return b.net
}

func (b *CloudHypervisor) SetNetworkEnabled(ctx context.Context, r hosttypes.Resource, enable bool) error {
	return b.netManager().SetEnabled(ctx, r, enable)
}

func (b *CloudHypervisor) InstallNetworkPolicy(ctx context.Context, r hosttypes.Resource, p *hosttypes.NetworkPolicy) error {
	return b.netManager().InstallPolicy(ctx, r, p)
}

func (b *CloudHypervisor) VerifyNetworkPolicy(ctx context.Context, r hosttypes.Resource, p *hosttypes.NetworkPolicy) error {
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
		cgroupCtrl:  strings.TrimSpace(string(controllers)),
		ipForwardOK: strings.TrimSpace(string(forwarding)) == "1",
	}, nil
}

func (b *CloudHypervisor) ValidateHostConfig(ctx context.Context, c hosttypes.Config) error {
	if err := hosttypes.CheckConfig(&c); err != nil {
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
	// Fast path: reuse verified host qualification when binary, receipt, cgroup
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
	if _, err := b.checkMkfsExt4(); err != nil {
		return err
	}
	if _, err := b.checkHypervisor(); err != nil {
		return err
	}
	if _, err := b.checkDevices(ctx); err != nil {
		return err
	}
	if _, err := b.checkCgroup(); err != nil {
		return err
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
