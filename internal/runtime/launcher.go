package runtime

import "io"

// VMMLauncherFlag triggers self-reexec into the isolated unprivileged Cloud
// Hypervisor launcher without retaining a persistent parent wrapper process.
const VMMLauncherFlag = "--internal-vmm-launcher"

// LauncherConfig is the JSON configuration piped to the self-reexec'd launcher
// child over stdin. The child enters the empty offline netns, constructs a
// private tmpfs root with minimal bind mounts (zero /dev/net/tun, zero virtual
// NICs), pivots root, drops capabilities and privileges to non-zero VMMUID/VMMGID,
// closes inherited fds >= 3, and execs cloud-hypervisor directly.
type LauncherConfig struct {
	InstanceID            string        `json:"instance_id"`
	CloudHypervisorBinary string        `json:"cloud_hypervisor_binary"`
	NetNSPath             string        `json:"netns_path"`
	JailRootDir           string        `json:"jail_root_dir"`
	RunIODir              string        `json:"run_io_dir"`
	CaptureDir            string        `json:"capture_dir"`
	RestoreDir            string        `json:"restore_dir,omitempty"`
	Boot                  ImageBootSpec `json:"boot"`
	VMMUID                uint32        `json:"vmm_uid"`
	VMMGID                uint32        `json:"vmm_gid"`
}

// Validate checks launcher paths, boot spec, and non-zero VMMUID/VMMGID.
func (c LauncherConfig) Validate() error {
	panic("unimplemented")
}

// LauncherReceipt is emitted by the launcher child over stdout before
// pivot_root and exec into cloud-hypervisor so the parent captures authentic
// host-namespace (PID, StartTime, BootID) identity.
type LauncherReceipt struct {
	PID       int    `json:"pid"`
	StartTime uint64 `json:"start_time"`
	BootID    string `json:"boot_id"`
}

// MaybeRunVMMLauncher checks whether args begins with VMMLauncherFlag.
// When false, it returns (false, 0) immediately so normal daemon startup
// proceeds. When true, it executes the isolated launcher sequence and never
// returns on successful exec (or returns handled=true with a non-zero exitCode).
func MaybeRunVMMLauncher(args []string, stdin io.Reader, stdout, stderr io.Writer) (handled bool, exitCode int) {
	if len(args) == 0 || args[0] != VMMLauncherFlag {
		return false, 0
	}
	panic("unimplemented")
}

// BuildKernelCmdline constructs the deterministic guest kernel command line
// matching guest/init ("console=hvc0 panic=-1 reboot=k sandbox.lower_serial=sandbox-root
// sandbox.upper_serial=sandbox-write" plus optional sandbox.data_serials).
// It never emits legacy L3 network parameters (ip= or sandbox.dns=).
func BuildKernelCmdline(dataSerials []string) (string, error) {
	panic("unimplemented")
}
