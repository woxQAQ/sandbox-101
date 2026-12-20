// Package runtime directly manages jailed Cloud Hypervisor v55.0 microVM
// processes inside exclusive leaf cgroup v2 boundaries, offline empty network
// namespaces (zero virtual NICs / zero L3 forwarding), private mount jails, and
// Control vsock RPCs without holding persistent state or credentials.
package runtime

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/protocol"
)

// Manager defines Silo's stateless Cloud Hypervisor runtime boundary invoked by
// internal/core.
type Manager interface {
	// PlanInstance provides the canonical paths and host boot ID for the
	// pre-launch reservation. It allocates no host resources.
	PlanInstance(instanceID string) (DestroyTarget, error)

	// ValidateHost verifies host prerequisites (/dev/kvm, cgroup v2 controllers,
	// pinned Cloud Hypervisor binary and receipt, non-root VMMUID/VMMGID).
	ValidateHost(ctx context.Context) error

	// CompatFingerprint returns the host VMM + kernel + CPU compatibility
	// fingerprint recorded in InstanceReceipt and Snapshot manifests.
	CompatFingerprint() (string, error)

	// StartInstance cold-boots a jailed Cloud Hypervisor instance in a fresh
	// exclusive leaf cgroup v2 and empty offline netns, polls ControlVsockPort
	// (2046) Ping until guest/agent reports ready, and returns its receipt.
	StartInstance(ctx context.Context, req StartRequest) (*InstanceReceipt, error)

	// RestoreInstance pre-validates RestoreDir/config.json (static private
	// memory, zero NICs or unauthorized devices, matching disk serial topology,
	// page-aligned memory-ranges; returns types.ErrCodeIncompatible on mismatch),
	// launches a jailed Cloud Hypervisor in a fresh cgroup v2 + empty netns,
	// invokes vm.restore with MemoryRestoreMode="CopyOnWrite" and Resume=false
	// (vCPUs remain paused until core finishes silo-egress binding and calls
	// ResumeVM), verifies /proc/<pid>/maps COW backing and (PID, StartTime),
	// and returns the new receipt.
	RestoreInstance(ctx context.Context, req RestoreRequest) (*InstanceReceipt, error)

	// PauseVM pauses the VMM's vCPUs via Cloud Hypervisor vm.pause.
	PauseVM(ctx context.Context, receipt InstanceReceipt) error

	// ResumeVM resumes paused vCPUs via Cloud Hypervisor vm.resume.
	ResumeVM(ctx context.Context, receipt InstanceReceipt) error

	// SaveState snapshots a paused VMM via vm.snapshot into destDir and fsyncs
	// {config.json, state.json, memory-ranges}.
	SaveState(ctx context.Context, receipt InstanceReceipt, destDir string) (SaveStateResult, error)

	// PingControl checks guest/agent readiness on ControlVsockPort (2046).
	PingControl(ctx context.Context, receipt InstanceReceipt) (protocol.ControlPingResponse, error)

	// SyncClock updates guest CLOCK_REALTIME on ControlVsockPort (2046).
	SyncClock(ctx context.Context, receipt InstanceReceipt, now time.Time) error

	// ReseedCRNG mixes 32..4096 bytes of fresh host entropy into the guest CRNG.
	ReseedCRNG(ctx context.Context, receipt InstanceReceipt, entropy []byte) (protocol.ControlReseedResponse, error)

	// ActivateGuest applies identity/hygiene activation and optional inherited
	// workload reset over ControlVsockPort (2046).
	ActivateGuest(ctx context.Context, receipt InstanceReceipt, req protocol.ControlActivateRequest) (protocol.ControlActivateResponse, error)

	// QuiesceGuest flushes guest state and optionally invokes FIFREEZE before
	// VMM pause and snapshot/fork.
	QuiesceGuest(ctx context.Context, receipt InstanceReceipt, freezeFS bool) (protocol.ControlQuiesceResponse, error)

	// UnquiesceGuest thaws the writable filesystem and restores workload
	// admission after online Capture or Fork.
	UnquiesceGuest(ctx context.Context, receipt InstanceReceipt) (protocol.ControlUnquiesceResponse, error)

	// VerifyAndAdopt performs fail-closed three-factor hot-adoption verification:
	// (a) host boot_id match, exclusive leaf cgroup presence containing PID, and
	// /proc/<pid>/stat StartTime match; (b) Cloud Hypervisor vm.info health with
	// zero net devices; (c) Control Ping health when VMStateRunning.
	VerifyAndAdopt(ctx context.Context, receipt InstanceReceipt) (AdoptResult, error)

	// DestroyInstance enforces exclusive leaf cgroup.kill teardown and waits for
	// cgroup.procs empty + cgroup.events populated==0 (or confirms host boot_id
	// changed), removes mounts, netns, sockets, RunDir, and leaf cgroup dir.
	// Returns an error wrapping ErrReleaseBlocked and preserves CgroupPath if
	// the cgroup fails to drain within ctx.
	DestroyInstance(ctx context.Context, target DestroyTarget) error
}

// CloudHypervisorManager is the direct Cloud Hypervisor v55.0 implementation of
// Manager without any cross-hypervisor abstraction layer.
type CloudHypervisorManager struct {
	cfg Config
}

var _ Manager = (*CloudHypervisorManager)(nil)

// NewCloudHypervisorManager validates cfg and returns a stateless
// CloudHypervisorManager.
func NewCloudHypervisorManager(cfg Config) (*CloudHypervisorManager, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.BuildReceiptPath == "" {
		cfg.BuildReceiptPath = cfg.CloudHypervisorBinary + ".json"
	}
	if cfg.ConsoleMode == "" {
		cfg.ConsoleMode = ConsoleModeNull
	}
	if cfg.GracefulShutdownTimeout == 0 {
		cfg.GracefulShutdownTimeout = DefaultGracefulShutdownTimeout
	}
	limits := &cfg.CgroupLimits
	if limits.MemoryOverheadMiB == 0 {
		limits.MemoryOverheadMiB = DefaultMemoryOverheadMiB
	}
	if limits.CPUWeight == 0 {
		limits.CPUWeight = DefaultCPUWeight
	}
	if limits.PidsMax == 0 {
		limits.PidsMax = DefaultPidsMax
	}
	return &CloudHypervisorManager{
		cfg: cfg,
	}, nil
}

func (m *CloudHypervisorManager) PlanInstance(id string) (DestroyTarget, error) {
	if !validID(id) {
		return DestroyTarget{}, errors.New("invalid instance ID")
	}
	t := m.target(id)
	if len(instanceEndpoints(t.RunDir).VsockSocketPath)+len("_2050") >= len(unix.RawSockaddrUnix{}.Path) {
		return DestroyTarget{}, errors.New("instance socket path too long")
	}
	boot, err := readBootID()
	if err != nil {
		return DestroyTarget{}, err
	}
	t.BootID = boot
	return t, nil
}

func (m *CloudHypervisorManager) target(id string) DestroyTarget {
	dir := filepath.Join(m.cfg.RunDir, id)
	return DestroyTarget{
		InstanceID: id,
		RunDir:     dir,
		NetNSPath:  filepath.Join(dir, "netns"),
		CgroupPath: filepath.Join(m.cfg.CgroupRoot, "inst-"+id),
	}
}
