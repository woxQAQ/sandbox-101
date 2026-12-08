package ch

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/erofs"
	hostnet "github.com/woxQAQ/silo/internal/host/net"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

type launchSpec struct {
	Resource hosttypes.Resource `json:"resource"`
	Binary   string             `json:"binary"`
	Root     string             `json:"root"`
	UID      uint32             `json:"uid"`
	GID      uint32             `json:"gid"`
}

// InternalLaunch is only called by engined's internal child entry. The kernel
// has already created its mount/PID/IPC/UTS namespaces and placed it directly in
// its cgroup. It execs CH in this same process: no resident supervisor exists.
func InternalLaunch(specPath string) error {
	runtime.LockOSThread()
	if os.Geteuid() != 0 {
		return fmt.Errorf("internal launcher requires root")
	}
	var s launchSpec
	if err := fsutil.ReadJSON(specPath, &s); err != nil {
		return err
	}
	if s.UID == 0 || s.GID == 0 {
		return fmt.Errorf("refusing privileged VMM identity")
	}
	if err := writeProcessReceipt(s.Resource); err != nil {
		return err
	}
	if err := enterNetNS(s.Resource); err != nil {
		return err
	}
	if err := mountRootSkeleton(s.Root); err != nil {
		return err
	}
	if err := bindLaunchMounts(s); err != nil {
		return err
	}
	if err := pivotLaunchRoot(s.Root); err != nil {
		return err
	}
	if err := dropLaunchPrivileges(s.UID, s.GID); err != nil {
		return err
	}
	return unix.Exec(
		"/bin/cloud-hypervisor",
		[]string{"cloud-hypervisor", "--api-socket", "/run/api.sock", "--seccomp", "true"},
		[]string{"PATH=/bin", "RUST_BACKTRACE=1"},
	)
}

func writeProcessReceipt(r hosttypes.Resource) error {
	// /proc still refers to the host mount here, giving the host PID even though
	// getpid() is 1 in our new PID namespace.
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return err
	}
	pid, err := strconv.Atoi(strings.Fields(string(stat))[0])
	if err != nil {
		return err
	}
	start, _, err := procStart(pid)
	if err != nil {
		return err
	}
	currentBootID, err := bootID()
	if err != nil {
		return err
	}
	return fsutil.WriteJSON(
		filepath.Join(r.RunDir, "process.json"),
		processReceipt{
			Instance:  r.Instance,
			PID:       pid,
			StartTime: start,
			BootID:    currentBootID,
		},
	)
}

func enterNetNS(r hosttypes.Resource) error {
	ns := hostnet.Names(r).Namespace
	netfd, err := unix.Open("/run/netns/"+ns, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	if err = unix.Setns(netfd, unix.CLONE_NEWNET); err != nil {
		_ = unix.Close(netfd)
		return err
	}
	return unix.Close(netfd)
}

func mountRootSkeleton(root string) error {
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		return err
	}
	// tmpfs prevents access through the mountpoint's old directory entries.
	if err := unix.Mount("tmpfs", root, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "mode=0755,size=16m"); err != nil {
		return err
	}
	for _, d := range []string{
		"boot",
		"images",
		"sandbox/ro",
		"disks",
		"run",
		"capture",
		"restore",
		"dev",
		"dev/net",
		"proc",
		"tmp",
		"bin",
	} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			return err
		}
	}
	return os.Chmod(filepath.Join(root, "tmp"), 0o1777)
}

func bindMount(root, src, rel string, ro bool) error {
	dst := filepath.Join(root, rel)
	st, err := os.Stat(src)
	if err != nil {
		return err
	}
	if st.IsDir() {
		if err = os.MkdirAll(dst, 0o755); err != nil {
			return err
		}
	} else {
		f, e := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY, 0o600)
		if e != nil {
			return e
		}
		if e = f.Close(); e != nil {
			return e
		}
	}
	if err = unix.Mount(src, dst, "", unix.MS_BIND, ""); err != nil {
		return err
	}
	flags := uintptr(unix.MS_BIND | unix.MS_REMOUNT | unix.MS_NOSUID)
	if ro {
		flags |= unix.MS_RDONLY
	}
	return unix.Mount("", dst, "", flags, "")
}

func bindLaunchMounts(s launchSpec) error {
	for _, item := range []struct {
		src string
		dst string
		ro  bool
	}{
		{s.Binary, "bin/cloud-hypervisor", true},
		{filepath.Join(s.Resource.ImageDir, "kernel"), "boot/kernel", true},
		{filepath.Join(s.Resource.ImageDir, "initramfs"), "boot/initramfs", true},
		{s.Resource.Disk, "disks/upper.raw", false},
		{filepath.Join(s.Resource.RunDir, "io"), "run", false},
		{filepath.Join(s.Resource.Dir, "capture"), "capture", false},
		{"/dev/kvm", "dev/kvm", false},
		{"/dev/net/tun", "dev/net/tun", false},
		{"/dev/null", "dev/null", false},
		{"/dev/zero", "dev/zero", false},
		{"/dev/urandom", "dev/urandom", false},
	} {
		if err := bindMount(s.Root, item.src, item.dst, item.ro); err != nil {
			return fmt.Errorf("bind %s: %w", item.dst, err)
		}
	}
	_, bindings, err := erofs.RuntimeImage(s.Resource)
	if err != nil {
		return err
	}
	for _, binding := range bindings {
		if err = bindMount(s.Root, binding.HostPath, strings.TrimPrefix(binding.GuestPath, "/"), true); err != nil {
			return fmt.Errorf("bind image device %s: %w", binding.Serial, err)
		}
	}
	if s.Resource.RestoreDir != "" {
		for _, name := range []string{"config.json", "state.json", "memory-ranges"} {
			if err = bindMount(s.Root, filepath.Join(s.Resource.RestoreDir, name), "restore/"+name, true); err != nil {
				return err
			}
		}
	}
	return nil
}

func pivotLaunchRoot(root string) error {
	if err := unix.Mount(
		"proc",
		filepath.Join(root, "proc"),
		"proc",
		unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC,
		"",
	); err != nil {
		return err
	}
	// pivot_root removes the old host root from the process's namespace entirely.
	old := filepath.Join(root, ".oldroot")
	if err := os.Mkdir(old, 0o700); err != nil {
		return err
	}
	if err := unix.Chdir(root); err != nil {
		return err
	}
	if err := unix.PivotRoot(".", ".oldroot"); err != nil {
		return err
	}
	if err := unix.Chdir("/"); err != nil {
		return err
	}
	if err := unix.Unmount("/.oldroot", unix.MNT_DETACH); err != nil {
		return err
	}
	return os.Remove("/.oldroot")
}

func dropLaunchPrivileges(uid, gid uint32) error {
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return err
	}
	for capNum := 0; ; capNum++ {
		if err := unix.Prctl(unix.PR_CAPBSET_DROP, uintptr(capNum), 0, 0, 0); err != nil {
			if errors.Is(err, unix.EINVAL) {
				break
			}
			return err
		}
	}
	if err := unix.Setgroups([]int{}); err != nil {
		return err
	}
	if err := unix.Setresgid(int(gid), int(gid), int(gid)); err != nil {
		return err
	}
	if err := unix.Setresuid(int(uid), int(uid), int(uid)); err != nil {
		return err
	}
	// Go runtime descriptors are CLOEXEC. Explicitly close any accidental inherited
	// descriptor as well, preserving only stdin/out/err for serial diagnostics.
	return unix.CloseRange(3, ^uint(0), unix.CLOSE_RANGE_CLOEXEC)
}
