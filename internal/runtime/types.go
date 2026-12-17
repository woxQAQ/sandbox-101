package runtime

import (
	"errors"
	"math"
	"path/filepath"
	"regexp"
	"strings"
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
	// EgressGID grants silo-egress traversal and listener creation only.
	// A zero value keeps the sockets private to the daemon and the VMM.
	EgressGID               uint32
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
	if !validPath(c.RunDir) || !validPath(c.CgroupRoot) || !validPath(c.CloudHypervisorBinary) {
		return errors.New("invalid host path")
	}
	if c.BuildReceiptPath != "" && !validPath(c.BuildReceiptPath) {
		return errors.New("invalid build receipt path")
	}
	if c.VMMUID == 0 || c.VMMGID == 0 || c.VMMUID == math.MaxUint32 || c.VMMGID == math.MaxUint32 {
		return errors.New("a dedicated non-root VMM identity is required")
	}
	if c.EgressGID == math.MaxUint32 {
		return errors.New("invalid egress group")
	}
	switch c.ConsoleMode {
	case "", ConsoleModeNull, ConsoleModeTty, ConsoleModeOff:
	default:
		return errors.New("invalid console mode")
	}
	if c.CgroupLimits.PidsMax < 0 || c.CgroupLimits.CPUWeight > 10000 || c.GracefulShutdownTimeout < 0 || strings.ContainsAny(c.IOMax, "\r\x00") {
		return errors.New("invalid runtime resource limits")
	}
	return nil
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
	if len(s.DataLayerPaths) > MaxDataLayerDevices {
		return errors.New("too many data disks")
	}
	for _, p := range append([]string{s.KernelPath, s.InitramfsPath, s.RootEROFSPath, s.WritableDiskPath}, s.DataLayerPaths...) {
		if !validPath(p) {
			return errors.New("invalid VM boot file path")
		}
	}
	return nil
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
	return protocol.EgressVsockEndpoint{
		SocketPath: e.VsockSocketPath,
		HTTPPort:   protocol.EgressHTTPVsockPort,
		SOCKS5Port: protocol.EgressSOCKS5VsockPort,
	}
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
	if !validID(r.InstanceID) || r.PID <= 0 || r.StartTime == 0 || r.BootID == "" {
		return errors.New("invalid VMM process identity")
	}
	if !validPath(r.CgroupPath) || !validPath(r.RunDir) || !validPath(r.NetNSPath) || r.CompatFingerprint == "" {
		return errors.New("incomplete instance receipt")
	}
	if r.Endpoints != instanceEndpoints(r.RunDir) {
		return errors.New("unexpected VMM endpoint")
	}
	return nil
}

// StartRequest specifies a cold-boot Cloud Hypervisor Instance.
type StartRequest struct {
	InstanceID string
	Shape      types.Shape
	Boot       ImageBootSpec
}

// Validate checks InstanceID, Shape, and Boot.
func (r StartRequest) Validate() error {
	if !validID(r.InstanceID) || r.Shape.VCPUs > math.MaxUint8 {
		return errors.New("invalid instance identity or CPU count")
	}
	return errors.Join(r.Shape.Validate(), r.Boot.Validate())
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
	if !validPath(r.RestoreDir) {
		return errors.New("invalid restore path")
	}
	return r.startRequest().Validate()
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
	return s == VMStateRunning || s == VMStatePaused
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
	if !validID(t.InstanceID) || (t.RunDir == "" && t.CgroupPath == "") {
		return errors.New("incomplete destroy target")
	}
	for _, p := range []string{t.RunDir, t.NetNSPath, t.CgroupPath} {
		if p != "" && !validPath(p) {
			return errors.New("invalid teardown path")
		}
	}
	return nil
}

var validID = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,127}$`).MatchString

func validPath(p string) bool {
	return filepath.IsAbs(p) && p != "/" && filepath.Clean(p) == p && !strings.ContainsRune(p, 0)
}

func (r RestoreRequest) startRequest() StartRequest {
	return StartRequest{
		InstanceID: r.InstanceID,
		Shape:      r.Shape,
		Boot:       r.Boot,
	}
}

func instanceEndpoints(dir string) Endpoints {
	return Endpoints{
		APISocketPath:   filepath.Join(dir, "io/api.sock"),
		VsockSocketPath: filepath.Join(dir, "io/vsock"),
	}
}
