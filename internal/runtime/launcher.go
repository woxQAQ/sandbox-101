package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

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
	if !validID(c.InstanceID) {
		return errors.New("invalid launcher instance ID")
	}
	// The kernel treats -1 as a request to leave a credential unchanged.
	if c.VMMUID == 0 || c.VMMGID == 0 || c.VMMUID == math.MaxUint32 || c.VMMGID == math.MaxUint32 {
		return errors.New("invalid VMM credentials")
	}
	paths := []string{c.CloudHypervisorBinary, c.NetNSPath, c.JailRootDir, c.RunIODir, c.CaptureDir}
	if c.RestoreDir != "" {
		paths = append(paths, c.RestoreDir)
	}
	for _, path := range paths {
		if !validPath(path) {
			return errors.New("invalid launcher path")
		}
	}
	return c.Boot.Validate()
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
	if len(args) != 1 || os.Getpid() != 1 {
		return true, 2
	}
	// Namespace membership and prctl state must follow this thread into exec.
	runtime.LockOSThread()
	if err := launchVMM(stdin, stdout); err != nil {
		_, _ = fmt.Fprintln(stderr, "VMM launcher:", err)
	}
	return true, 1
}

func launchVMM(stdin io.Reader, stdout io.Writer) error {
	var config LauncherConfig
	decoder := json.NewDecoder(stdin)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return err
	}
	if err := config.Validate(); err != nil {
		return err
	}
	receipt, err := launcherIdentity()
	if err != nil {
		return err
	}
	if err := enterNetwork(config.NetNSPath); err != nil {
		return err
	}
	if err := json.NewEncoder(stdout).Encode(receipt); err != nil {
		return err
	}
	if err := redirectStdio(); err != nil {
		return err
	}
	if err := mountJail(config); err != nil {
		return err
	}
	if err := dropPrivileges(int(config.VMMUID), int(config.VMMGID)); err != nil {
		return err
	}
	if err := unix.CloseRange(3, math.MaxUint32, unix.CLOSE_RANGE_CLOEXEC); err != nil {
		return err
	}
	unix.Umask(0o077)
	args := []string{jailBinary, "--api-socket", "/run/api.sock", "--seccomp", "true"}
	return unix.Exec(jailBinary, args, nil)
}

// The inherited procfs still reports IDs in the daemon's PID namespace.
// The comm field may contain spaces and closing parentheses.
func launcherIdentity() (LauncherReceipt, error) {
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return LauncherReceipt{}, err
	}
	line := string(stat)
	pidText, _, _ := strings.Cut(line, " ")
	pid, err := strconv.Atoi(pidText)
	fields := strings.Fields(line[strings.LastIndexByte(line, ')')+1:])
	if err != nil || pid <= 1 || len(fields) < 2 {
		return LauncherReceipt{}, errors.New("expected host procfs")
	}
	parent, err := strconv.Atoi(fields[1])
	if err != nil || parent <= 0 {
		return LauncherReceipt{}, errors.New("missing launcher parent")
	}
	for _, ns := range []string{"mnt", "ipc", "uts"} {
		self, err := os.Stat("/proc/self/ns/" + ns)
		if err != nil {
			return LauncherReceipt{}, err
		}
		other, err := os.Stat(fmt.Sprintf("/proc/%d/ns/%s", parent, ns))
		if err != nil {
			return LauncherReceipt{}, err
		}
		if os.SameFile(self, other) {
			return LauncherReceipt{}, fmt.Errorf("shared launcher namespace %s", ns)
		}
	}
	start, err := processStart(pid)
	if err != nil {
		return LauncherReceipt{}, err
	}
	boot, err := readBootID()
	if err != nil {
		return LauncherReceipt{}, err
	}
	return LauncherReceipt{
		PID:       pid,
		StartTime: start,
		BootID:    boot,
	}, nil
}

var dataSerialPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,20}$`)

// BuildKernelCmdline constructs the deterministic guest kernel command line
// matching guest/init ("console=hvc0 panic=-1 reboot=k sandbox.lower_serial=sandbox-root
// sandbox.upper_serial=sandbox-write" plus optional sandbox.data_serials).
// It never emits legacy L3 network parameters (ip= or sandbox.dns=).
func BuildKernelCmdline(dataSerials []string) (string, error) {
	const base = "console=hvc0 panic=-1 reboot=k sandbox.lower_serial=" + RootDiskSerial +
		" sandbox.upper_serial=" + WritableDiskSerial
	if len(dataSerials) == 0 {
		return base, nil
	}
	if len(dataSerials) > MaxDataLayerDevices {
		return "", errors.New("too many data disks")
	}
	seen := map[string]bool{
		RootDiskSerial:     true,
		WritableDiskSerial: true,
	}
	for _, serial := range dataSerials {
		if seen[serial] || !dataSerialPattern.MatchString(serial) {
			return "", errors.New("invalid or duplicate data disk serial")
		}
		seen[serial] = true
	}
	return base + " sandbox.data_serials=" + strings.Join(dataSerials, ","), nil
}
