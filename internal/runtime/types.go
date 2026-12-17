package runtime

import (
	"errors"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// ErrReleaseBlocked is returned by DestroyInstance when an Instance's exclusive
// leaf cgroup v2 fails to drain to populated=0 before ctx expires (for example
// due to uninterruptible kernel I/O). Callers must keep the Instance in
// releasing state so its hard capacity remains reserved until teardown succeeds.
var ErrReleaseBlocked = errors.New("instance cgroup release blocked")

// Runtime defaults, console modes, and fixed virtio block serial roles matching
// guest/init.
const (
	MaxDataLayerDevices = 16

	ConsoleModeNull = "Null"
	ConsoleModeOff  = "Off"
	ConsoleModeTty  = "Tty"

	RootDiskSerial     = "sandbox-root"
	WritableDiskSerial = "sandbox-write"

	DefaultMemoryOverheadMiB       uint32 = 128
	DefaultPidsMax                 int64  = 128
	DefaultCPUWeight               uint32 = 100
	DefaultGracefulShutdownTimeout        = 5 * time.Second
)

// CgroupLimits bounds host resource consumption for each Instance's exclusive
// leaf cgroup v2.
type CgroupLimits struct {
	MemoryOverheadMiB uint32
	PidsMax           int64
	CPUBurstUs        uint64
	CPUWeight         uint32
}

// Config configures the stateless Cloud Hypervisor runtime manager.
// VMMUID and VMMGID must both be non-zero; root VMM execution is refused.
type Config struct {
	RunDir                  string
	CloudHypervisorBinary   string
	BuildReceiptPath        string
	CgroupRoot              string
	IOMax                   string
	CgroupLimits            CgroupLimits
	VMMUID                  uint32
	VMMGID                  uint32
	ConsoleMode             string
	GracefulShutdownTimeout time.Duration
}

// Validate verifies required paths, non-root VMMUID/VMMGID, console mode, and
// cgroup limits.
func (c Config) Validate() error {
	panic("unimplemented")
}

// ImageBootSpec carries the host paths of the kernel, initramfs, read-only
// EROFS volumes, and exclusive writable disk mapped by core from storage
// artifacts so runtime stays decoupled from internal/storage.
type ImageBootSpec struct {
	KernelPath       string   `json:"kernel_path"`
	InitramfsPath    string   `json:"initramfs_path"`
	RootEROFSPath    string   `json:"root_erofs_path"`
	DataLayerPaths   []string `json:"data_layer_paths,omitempty"`
	WritableDiskPath string   `json:"writable_disk_path"`
}

// Validate checks required boot paths and enforces len(DataLayerPaths) <= MaxDataLayerDevices.
func (s ImageBootSpec) Validate() error {
	panic("unimplemented")
}

// Endpoints identifies the host-side Cloud Hypervisor control API socket and
// hybrid-vsock multiplexer socket for one Instance.
type Endpoints struct {
	APISocketPath   string `json:"api_socket_path"`
	VsockSocketPath string `json:"vsock_socket_path"`
}

// EgressEndpoint returns the anchored vsock endpoint descriptor handed to
// silo-egress for outbound HTTP (2049) and SOCKS5 (2050) proxying.
func (e Endpoints) EgressEndpoint() protocol.EgressVsockEndpoint {
	panic("unimplemented")
}

// InstanceReceipt is the immutable physical process and isolation receipt
// serialized by core into store.InstanceRecord.Receipt for hot adoption and
// cgroup-bounded teardown.
type InstanceReceipt struct {
	InstanceID        string    `json:"instance_id"`
	PID               int       `json:"pid"`
	StartTime         uint64    `json:"start_time"`
	BootID            string    `json:"boot_id"`
	CgroupPath        string    `json:"cgroup_path"`
	NetNSPath         string    `json:"netns_path"`
	RunDir            string    `json:"run_dir"`
	Endpoints         Endpoints `json:"endpoints"`
	CompatFingerprint string    `json:"compat_fingerprint"`
}

// Validate checks that required receipt fields are populated.
func (r InstanceReceipt) Validate() error {
	panic("unimplemented")
}

// StartRequest specifies a cold-boot Cloud Hypervisor Instance.
type StartRequest struct {
	InstanceID string
	Shape      types.Shape
	Boot       ImageBootSpec
}

// Validate checks InstanceID, Shape, and Boot.
func (r StartRequest) Validate() error {
	panic("unimplemented")
}

// RestoreRequest specifies a COW-mapped Cloud Hypervisor restore from a
// host RestoreDir containing {config.json, state.json, memory-ranges} (used for
// Snapshot restore, Resume, and running Fork).
type RestoreRequest struct {
	InstanceID string
	Shape      types.Shape
	Boot       ImageBootSpec
	RestoreDir string
}

// Validate checks InstanceID, Shape, Boot, and RestoreDir.
func (r RestoreRequest) Validate() error {
	panic("unimplemented")
}

// SaveStateResult holds the fsynced Cloud Hypervisor snapshot artifact paths
// written into the caller-specified destination directory.
type SaveStateResult struct {
	ConfigPath string
	StatePath  string
	MemoryPath string
}

// VMState reports the observed Cloud Hypervisor execution state on adoption.
type VMState string

const (
	VMStateRunning VMState = "running"
	VMStatePaused  VMState = "paused"
)

// Valid reports whether s is a defined VMState.
func (s VMState) Valid() bool {
	panic("unimplemented")
}

// AdoptResult summarizes a verified hot-adopted Instance.
type AdoptResult struct {
	State   VMState
	Receipt InstanceReceipt
}

// DestroyTarget identifies an Instance for idempotent cgroup-bounded teardown.
// Teardown remains possible even when a crash occurred before a full
// InstanceReceipt was persisted, using pre-allocated CgroupPath/RunDir/NetNSPath.
type DestroyTarget struct {
	InstanceID string
	CgroupPath string
	RunDir     string
	NetNSPath  string
	BootID     string
	Receipt    *InstanceReceipt
}

// Validate checks that DestroyTarget carries at least an InstanceID and
// CgroupPath or RunDir for confined cleanup.
func (t DestroyTarget) Validate() error {
	panic("unimplemented")
}
