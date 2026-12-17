// Package runtime directly manages jailed Cloud Hypervisor v55.0 microVM
// processes inside exclusive leaf cgroup v2 boundaries, offline empty network
// namespaces (zero virtual NICs / zero L3 forwarding), private mount jails, and
// Control vsock RPCs without holding persistent state or credentials.
package runtime

import (
	"context"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

// Manager defines Silo's stateless Cloud Hypervisor runtime boundary invoked by
// internal/core.
type Manager interface {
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
type CloudHypervisorManager struct{}

var _ Manager = (*CloudHypervisorManager)(nil)

// NewCloudHypervisorManager validates cfg and returns a stateless
// CloudHypervisorManager.
func NewCloudHypervisorManager(cfg Config) (*CloudHypervisorManager, error) {
	panic("unimplemented")
}

// ValidateHost verifies host KVM, cgroup v2, and Cloud Hypervisor prerequisites.
func (m *CloudHypervisorManager) ValidateHost(ctx context.Context) error {
	panic("unimplemented")
}

// CompatFingerprint computes the host VMM/kernel/CPU compatibility fingerprint.
func (m *CloudHypervisorManager) CompatFingerprint() (string, error) {
	panic("unimplemented")
}

// StartInstance cold-boots a jailed Cloud Hypervisor Instance until Control ready.
func (m *CloudHypervisorManager) StartInstance(ctx context.Context, req StartRequest) (*InstanceReceipt, error) {
	panic("unimplemented")
}

// RestoreInstance restores a paused COW-mapped Cloud Hypervisor Instance.
func (m *CloudHypervisorManager) RestoreInstance(ctx context.Context, req RestoreRequest) (*InstanceReceipt, error) {
	panic("unimplemented")
}

// PauseVM pauses the target VMM's vCPUs.
func (m *CloudHypervisorManager) PauseVM(ctx context.Context, receipt InstanceReceipt) error {
	panic("unimplemented")
}

// ResumeVM resumes the target VMM's paused vCPUs.
func (m *CloudHypervisorManager) ResumeVM(ctx context.Context, receipt InstanceReceipt) error {
	panic("unimplemented")
}

// SaveState snapshots a paused VMM into destDir and fsyncs the artifact triple.
func (m *CloudHypervisorManager) SaveState(ctx context.Context, receipt InstanceReceipt, destDir string) (SaveStateResult, error) {
	panic("unimplemented")
}

// PingControl queries guest/agent control readiness on ControlVsockPort (2046).
func (m *CloudHypervisorManager) PingControl(ctx context.Context, receipt InstanceReceipt) (protocol.ControlPingResponse, error) {
	panic("unimplemented")
}

// SyncClock sets guest wall-clock time over ControlVsockPort (2046).
func (m *CloudHypervisorManager) SyncClock(ctx context.Context, receipt InstanceReceipt, now time.Time) error {
	panic("unimplemented")
}

// ReseedCRNG injects host entropy into the guest CRNG over ControlVsockPort (2046).
func (m *CloudHypervisorManager) ReseedCRNG(ctx context.Context, receipt InstanceReceipt, entropy []byte) (protocol.ControlReseedResponse, error) {
	panic("unimplemented")
}

// ActivateGuest sends ControlActivateRequest over ControlVsockPort (2046).
func (m *CloudHypervisorManager) ActivateGuest(ctx context.Context, receipt InstanceReceipt, req protocol.ControlActivateRequest) (protocol.ControlActivateResponse, error) {
	panic("unimplemented")
}

// QuiesceGuest flushes and optionally freezes the guest writable filesystem.
func (m *CloudHypervisorManager) QuiesceGuest(ctx context.Context, receipt InstanceReceipt, freezeFS bool) (protocol.ControlQuiesceResponse, error) {
	panic("unimplemented")
}

// UnquiesceGuest thaws the guest writable filesystem and resumes workload admission.
func (m *CloudHypervisorManager) UnquiesceGuest(ctx context.Context, receipt InstanceReceipt) (protocol.ControlUnquiesceResponse, error) {
	panic("unimplemented")
}

// VerifyAndAdopt verifies host boot_id, cgroup/StartTime, vm.info, and Control Ping.
func (m *CloudHypervisorManager) VerifyAndAdopt(ctx context.Context, receipt InstanceReceipt) (AdoptResult, error) {
	panic("unimplemented")
}

// DestroyInstance terminates the Instance's leaf cgroup and cleans host artifacts.
func (m *CloudHypervisorManager) DestroyInstance(ctx context.Context, target DestroyTarget) error {
	panic("unimplemented")
}
