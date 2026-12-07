//go:build linux

package hostnet

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"

	"golang.org/x/sys/unix"

	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

const netnsRunDir = "/run/netns"

var netnsRunDirMu sync.Mutex

// Endpoints holds the deterministic network namespace, link names, and IPv4
// addresses derived for a VM resource slot.
type Endpoints struct {
	Namespace string
	Host      string
	Peer      string
	Mapped    string
	HostIP    string
	PeerIP    string
}

// Names derives the deterministic namespace, host/peer veth names, and IPv4
// addresses for a VM resource slot.
func Names(r hosttypes.Resource) Endpoints {
	n := r.Slot * 2
	return Endpoints{
		Namespace: "sbe-" + r.NetworkToken,
		Host:      fmt.Sprintf("sb%05dh", r.Slot),
		Peer:      "uplink",
		Mapped:    fmt.Sprintf("10.200.%d.%d", r.Slot/256, r.Slot%256),
		HostIP:    fmt.Sprintf("10.201.%d.%d", n/256, n%256+1),
		PeerIP:    fmt.Sprintf("10.201.%d.%d", n/256, n%256),
	}
}

// alias returns the kernel link alias tying host/namespace interfaces to r.
func alias(r hosttypes.Resource) string {
	return "sandbox-engine:" + r.VMID + ":" + r.NetworkToken
}

func netnsPath(ns string) string {
	return filepath.Join(netnsRunDir, ns)
}

// ensureNetNSRunDir prepares /run/netns using the same shared-mount convention
// as iproute2 so external `ip netns` invocations do not shadow existing entries.
func ensureNetNSRunDir() error {
	netnsRunDirMu.Lock()
	defer netnsRunDirMu.Unlock()

	if err := os.MkdirAll(netnsRunDir, 0o755); err != nil {
		return err
	}
	if err := unix.Mount("", netnsRunDir, "none", unix.MS_SHARED|unix.MS_REC, ""); err != nil {
		if bindErr := unix.Mount(netnsRunDir, netnsRunDir, "none", unix.MS_BIND|unix.MS_REC, ""); bindErr != nil {
			return fmt.Errorf("bind-mount %s: %w", netnsRunDir, bindErr)
		}
		if shareErr := unix.Mount("", netnsRunDir, "none", unix.MS_SHARED|unix.MS_REC, ""); shareErr != nil {
			return fmt.Errorf("mark %s shared: %w", netnsRunDir, shareErr)
		}
	}
	return nil
}

// createNamedNetNS creates /run/netns/<ns> in a new network namespace, invokes
// setup while attached to that namespace, and always restores the caller thread
// to its original network namespace before returning.
func createNamedNetNS(ns string, setup func() error) error {
	if err := ensureNetNSRunDir(); err != nil {
		return err
	}
	target := netnsPath(ns)
	if _, err := os.Stat(target); err == nil {
		return fmt.Errorf("network namespace exists without completed ownership receipt; preserve and diagnose %s", ns)
	} else if !os.IsNotExist(err) {
		return err
	}

	runtime.LockOSThread()
	origFD, err := unix.Open("/proc/self/ns/net", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		runtime.UnlockOSThread()
		return err
	}

	var runErr error
	defer func() {
		restoreErr := unix.Setns(origFD, unix.CLONE_NEWNET)
		_ = unix.Close(origFD)
		if restoreErr != nil {
			panic(fmt.Sprintf("cannot restore engine network namespace: %v", restoreErr))
		}
		runtime.UnlockOSThread()
	}()

	if err := unix.Unshare(unix.CLONE_NEWNET); err != nil {
		return fmt.Errorf("unshare network namespace: %w", err)
	}
	file, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_RDONLY, 0o444)
	if err != nil {
		return err
	}
	_ = file.Close()

	threadNS := fmt.Sprintf("/proc/%d/task/%d/ns/net", os.Getpid(), unix.Gettid())
	if err := unix.Mount(threadNS, target, "none", unix.MS_BIND, ""); err != nil {
		_ = os.Remove(target)
		return fmt.Errorf("bind-mount network namespace %s: %w", target, err)
	}
	if setup != nil {
		runErr = setup()
	}
	return runErr
}

func deleteNamedNetNS(ns string) error {
	target := netnsPath(ns)
	// Unmount repeatedly until EINVAL/ENOENT in case an external tool (such as
	// iproute2's recursive bind-mount of /run/netns) stacked duplicate mounts.
	for range 16 {
		err := unix.Unmount(target, unix.MNT_DETACH)
		if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
			break
		}
		if err != nil {
			return err
		}
	}
	if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// runInNetNS executes fn on a locked OS thread attached to the namespace at nsPath,
// unconditionally restoring the original namespace before unlocking the thread.
func runInNetNS(nsPath string, fn func() error) error {
	runtime.LockOSThread()
	origFD, err := unix.Open("/proc/self/ns/net", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		runtime.UnlockOSThread()
		return err
	}
	targetFD, err := unix.Open(nsPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		_ = unix.Close(origFD)
		runtime.UnlockOSThread()
		return err
	}
	err = unix.Setns(targetFD, unix.CLONE_NEWNET)
	_ = unix.Close(targetFD)
	if err != nil {
		_ = unix.Close(origFD)
		runtime.UnlockOSThread()
		return err
	}
	fnErr := fn()
	restoreErr := unix.Setns(origFD, unix.CLONE_NEWNET)
	_ = unix.Close(origFD)
	if restoreErr != nil {
		panic(fmt.Sprintf("cannot restore engine network namespace: %v", restoreErr))
	}
	runtime.UnlockOSThread()
	return fnErr
}

// writeSysctl writes value to an existing /proc/sys control file without
// creating regular files if the kernel knob is absent.
func writeSysctl(path, value string) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, writeErr := f.WriteString(value)
	closeErr := f.Close()
	return errors.Join(writeErr, closeErr)
}

// createPersistentTap creates a persistent TAP device owned by ownerUID in the
// caller's current network namespace (matching `ip tuntap add dev <name> mode tap user <uid>`).
func createPersistentTap(name string, ownerUID uint32) error {
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = unix.Close(fd)
	}()
	req, err := unix.NewIfreq(name)
	if err != nil {
		return err
	}
	req.SetUint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR)
	if err := unix.IoctlIfreq(fd, unix.TUNSETIFF, req); err != nil {
		return fmt.Errorf("TUNSETIFF %s: %w", name, err)
	}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), uintptr(unix.TUNSETOWNER), uintptr(ownerUID)); errno != 0 {
		return fmt.Errorf("TUNSETOWNER %s uid=%d: %w", name, ownerUID, errno)
	}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), uintptr(unix.TUNSETPERSIST), uintptr(1)); errno != 0 {
		return fmt.Errorf("TUNSETPERSIST %s: %w", name, errno)
	}
	return nil
}

// OpenTapInNamespace attaches to r's network namespace on a locked thread,
// opens /dev/net/tun bound to tap0, and restores the original namespace before
// returning the file descriptor for SCM_RIGHTS handoff to Cloud Hypervisor.
func OpenTapInNamespace(r hosttypes.Resource) (*os.File, error) {
	ns := Names(r).Namespace
	var fd int
	err := runInNetNS(netnsPath(ns), func() error {
		var openErr error
		fd, openErr = unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
		if openErr != nil {
			return openErr
		}
		req, reqErr := unix.NewIfreq("tap0")
		if reqErr != nil {
			_ = unix.Close(fd)
			return reqErr
		}
		req.SetUint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR)
		if ioctlErr := unix.IoctlIfreq(fd, unix.TUNSETIFF, req); ioctlErr != nil {
			_ = unix.Close(fd)
			return ioctlErr
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "tap0"), nil
}
