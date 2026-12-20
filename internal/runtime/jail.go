package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

const jailBinary = "/bin/cloud-hypervisor"

func enterNetwork(path string) error {
	ns, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() {
		_ = ns.Close()
	}()
	target, err := ns.Stat()
	if err != nil {
		return err
	}
	current, err := os.Stat("/proc/thread-self/ns/net")
	if err != nil {
		return err
	}
	if os.SameFile(current, target) {
		return errors.New("refusing inherited network namespace")
	}
	return unix.Setns(int(ns.Fd()), unix.CLONE_NEWNET)
}

func redirectStdio() error {
	fd, err := unix.Open("/dev/null", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = unix.Close(fd)
	}()
	for dest := 0; dest < 3; dest++ {
		if err := unix.Dup3(fd, dest, 0); err != nil {
			return err
		}
	}
	return nil
}

func mountJail(c LauncherConfig) error {
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		return err
	}
	const restricted = unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC
	if err := unix.Mount("tmpfs", c.JailRootDir, "tmpfs", restricted, "mode=0755,size=1m"); err != nil {
		return err
	}
	if err := unix.Chdir(c.JailRootDir); err != nil {
		return err
	}
	// A restrictive daemon umask must not block traversal after setresuid.
	previousMask := unix.Umask(0o022)
	defer unix.Umask(previousMask)
	for _, dir := range []string{"bin", "boot", "images", "disks", "run", "capture", "dev", "proc"} {
		if err := unix.Mkdir(dir, 0o755); err != nil {
			return err
		}
	}
	if c.RestoreDir != "" {
		if err := unix.Mkdir("restore", 0o755); err != nil {
			return err
		}
	}
	for _, bind := range jailBinds(c) {
		if err := bind.mount(); err != nil {
			return fmt.Errorf("bind %s: %w", bind.target, err)
		}
	}
	if err := unix.Mount("proc", "proc", "proc", restricted|unix.MS_RDONLY, ""); err != nil {
		return err
	}
	if err := unix.Mount("", ".", "", restricted|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
		return err
	}
	// Stack the old root on the new one. The cwd remains on the new mount,
	// so umount(".") resolves to the stacked old root without a staging dir.
	if err := unix.PivotRoot(".", "."); err != nil {
		return err
	}
	if err := unix.Unmount(".", unix.MNT_DETACH); err != nil {
		return err
	}
	return unix.Chdir("/")
}

type jailBind struct {
	source string
	target string
	flags  uintptr
}

func jailBinds(c LauncherConfig) []jailBind {
	const (
		writable = unix.MS_NODEV | unix.MS_NOEXEC
		readOnly = writable | unix.MS_RDONLY
	)
	binds := []jailBind{
		{c.CloudHypervisorBinary, jailBinary, unix.MS_RDONLY | unix.MS_NODEV},
		{c.Boot.KernelPath, "/boot/kernel", readOnly},
		{c.Boot.InitramfsPath, "/boot/initramfs", readOnly},
		{c.Boot.RootEROFSPath, "/images/root.erofs", readOnly},
		{c.Boot.WritableDiskPath, "/disks/upper.raw", writable},
		{c.RunIODir, "/run", writable},
		{c.CaptureDir, "/capture", writable},
	}
	for i, path := range c.Boot.DataLayerPaths {
		binds = append(binds, jailBind{path, dataDiskPath(i), readOnly})
	}
	if c.RestoreDir != "" {
		for _, name := range captureFiles {
			binds = append(binds, jailBind{filepath.Join(c.RestoreDir, name), "/restore/" + name, readOnly})
		}
	}
	for _, device := range []string{"/dev/kvm", "/dev/null", "/dev/zero", "/dev/urandom"} {
		binds = append(binds, jailBind{device, device, unix.MS_NOEXEC})
	}
	return binds
}

func (b jailBind) mount() error {
	// Only the two directory targets already exist in the fresh tmpfs.
	target := "." + b.target
	if b.target != "/run" && b.target != "/capture" {
		fd, err := unix.Open(target, unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0o600)
		if err != nil {
			return err
		}
		if err := unix.Close(fd); err != nil {
			return err
		}
	}
	if err := unix.Mount(b.source, target, "", unix.MS_BIND, ""); err != nil {
		return err
	}
	return unix.Mount("", target, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_NOSUID|b.flags, "")
}

func dropPrivileges(uid, gid int) error {
	// Probe the running kernel's capability range, including capabilities
	// added after the headers used to build the launcher.
	for capID := uintptr(0); ; capID++ {
		err := unix.Prctl(unix.PR_CAPBSET_DROP, capID, 0, 0, 0)
		if errors.Is(err, unix.EINVAL) {
			break
		}
		if err != nil {
			return err
		}
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return err
	}
	if err := syscall.Setgroups(nil); err != nil {
		return err
	}
	if err := unix.Setresgid(gid, gid, gid); err != nil {
		return err
	}
	return unix.Setresuid(uid, uid, uid)
}
