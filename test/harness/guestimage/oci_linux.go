// Package guestimage provides OCI rootfs fixture construction and standalone
// Cloud Hypervisor VM driving utilities for guest-image E2E tests.
package guestimage

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ocidigest "github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/test/oci"
)

// RawWriteChecks verifies inside the guest (as UID 0 before agent start) that
// readonly virtio-blk devices reject raw writes with EROFS/EACCES/EPERM.
const RawWriteChecks = `set -eux
export PATH=/bin LC_ALL=C
umask 022
[ "$(id -u)" = 0 ]
count=0
printf '' > /run/fixture-raw-proof
for serial_file in /sys/block/*/serial; do
  serial=$(cat "$serial_file")
  case "$serial" in sandbox-root|sandbox-data-*) ;; *) continue ;; esac
  block=${serial_file%/serial}
  device=/dev/${block##*/}
  [ -b "$device" ]
  [ -w "$device" ]
  [ "$(cat "$block/ro")" = 1 ]
  dd if="$device" of=/dev/null bs=512 count=1
  if dd if=/dev/zero of="$device" bs=512 count=1 conv=notrunc 2>/run/fixture-raw-error; then
    exit 1
  fi
  error=$(cat /run/fixture-raw-error)
  printf '%s\n' "$error" >&2
  case "$error" in
    *'Read-only file system'*) reason=EROFS ;;
    *'Permission denied'*) reason=EACCES ;;
    *'Operation not permitted'*) reason=EPERM ;;
    *) exit 1 ;;
  esac
  printf 'uid=0 serial=%s readonly=1 rejected=%s\n' "$serial" "$reason" >> /run/fixture-raw-proof
  count=$((count + 1))
done
[ "$count" -gt 0 ]
printf 'guest-root-raw-write-protection-ok\n' >> /run/fixture-raw-proof
`

// FileViewChecks verifies the guest's mounted EROFS/OverlayFS view, UID/GID,
// hardlinks, whiteouts, opaque dirs, setid bits, POSIX ACLs, and capabilities.
const FileViewChecks = `set -eux
export PATH=/bin
[ "$(id -u)" = 1000 ]
[ "$(stat -c '%u:%g:%a' /)" = '0:0:755' ]
[ "$(cat /proc/1/comm)" = systemd ]
raw_proof=$(cat /run/fixture-raw-proof)
case "$raw_proof" in *guest-root-raw-write-protection-ok*) ;; *) exit 1 ;; esac
printf '%s\n' "$raw_proof"
[ "$(stat -f -c %T /run/sandbox-boot/lower)" = erofs ]
[ "$(stat -f -c %T /)" = overlayfs ]
[ "$(cat /fixture/regular)" = contents ]
[ "$(stat -c '%u:%g:%a:%Y' /fixture/regular)" = '123:456:644:1700000000' ]
[ "$(stat -c '%i' /fixture/regular)" = "$(stat -c '%i' /fixture/hard)" ]
[ "$(stat -c '%i' /fixture/regular)" = "$(stat -c '%i' /fixture/cross-layer-hard)" ]
[ "$(cat /fixture/implicit/deep/value)" = implicit ]
[ "$(cat /fixture/duplicate)" = last ]
[ "$(stat -c '%u:%g:%a:%Y' /run/sandbox-boot/lower)" = '0:0:755:1700000001' ]
[ "$(getfattr --only-values -n user.shared-root /run/sandbox-boot/lower 2>/dev/null)" = retained ]
[ "$(readlink /fixture/symbolic)" = regular ]
[ "$(getfattr --only-values -n user.fixture /fixture/regular 2>/dev/null)" = retained ]
[ "$(cat /fixture/replaced)" = top ]
[ ! -e /fixture/removed ]
[ ! -e /fixture/opaque/old ]
[ "$(cat /fixture/opaque/new)" = new ]
[ "$(stat -c '%a' /fixture/setid)" = 6755 ]
acl=$(getfacl -cpn /fixture/acl)
case "$acl" in *'user:1000:r--'*) ;; *) exit 1 ;; esac
getfattr --only-values -n security.capability /fixture/capability >/tmp/capability
[ "$(stat -c %s /tmp/capability)" = 20 ]
[ ! -w /etc ]
[ ! -w /var/lib ]
[ ! -w /run/sandbox-boot/lower/fixture/regular ]
if printf forbidden >> /run/sandbox-boot/lower/fixture/regular 2>/dev/null; then exit 1; fi
printf writable > /workspace/file-view-check
[ "$(cat /workspace/file-view-check)" = writable ]
printf 'guest-file-view-ok\n'
`

// agentKillerScript waits for workload/cgroup.freeze == 1 + frozen 1, lets
// sandbox-agent flush its freeze reply over vsock, records the agent PID, and
// SIGKILLs it so systemd Restart=on-failure exercises frozen-state recovery.
const agentKillerScript = `set -eu
export PATH=/bin:/usr/bin LC_ALL=C
[ -e /tmp/kill-sandbox-agent-when-frozen ] || exit 0
i=0
while [ "$i" -lt 100 ]; do
  agent_pid=""
  unit_dir=""
  for comm in /proc/[0-9]*/comm; do
    [ -r "$comm" ] || continue
    if [ "$(cat "$comm" 2>/dev/null || true)" = "sandbox-agent" ]; then
      pid_dir=${comm%/comm}
      cg=$(cat "$pid_dir/cgroup" 2>/dev/null || true)
      case "$cg" in
        0::*/sandbox-agent.service/agent)
          rel=${cg#0::}
          unit_dir="/sys/fs/cgroup${rel%/agent}"
          agent_pid=${pid_dir#/proc/}
          break
          ;;
      esac
    fi
  done
  if [ -n "$agent_pid" ] && [ -n "$unit_dir" ]; then
    fr=$(cat "$unit_dir/workload/cgroup.freeze" 2>/dev/null || true)
    ev=$(cat "$unit_dir/workload/cgroup.events" 2>/dev/null || true)
    frozen_ok=0
    while IFS= read -r line; do
      if [ "$line" = "frozen 1" ]; then
        frozen_ok=1
        break
      fi
    done <<EOF
$ev
EOF
    if [ "$fr" = "1" ] && [ "$frozen_ok" = 1 ]; then
      sleep 0.5
      if [ "$(cat "$unit_dir/workload/cgroup.freeze" 2>/dev/null || true)" = "1" ]; then
        printf '%s\n' "$agent_pid" > /tmp/killed-agent.pid
        rm -f /tmp/kill-sandbox-agent-when-frozen
        kill -9 "$agent_pid"
        exit 0
      fi
    fi
  fi
  sleep 0.05
  i=$((i + 1))
done
exit 1
`

// Materials locates the kernel, packaged guest binaries, and rootfs tree used
// to synthesize an OCI runtime layer.
type Materials struct {
	Kernel         string
	GuestDirectory string
	RootFS         string
}

// RequiredInput reads an absolute path from environment variable name or fails t.
func RequiredInput(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" || !filepath.IsAbs(value) {
		t.Fatalf("%s must be an absolute configured path", name)
	}
	return value
}

// RunImageTool executes an external image utility (e.g. readelf, mkfs.ext4) with a 2m bound.
func RunImageTool(t *testing.T, tool string, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, tool, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v: %s", tool, err, out)
	}
	return out
}

// RuntimeLayer constructs an OCI image layer combining a guest rootfs tree with
// the boot contract kernel, initramfs, sandbox-agent, and systemd service units.
func RuntimeLayer(t *testing.T, layout string, materials Materials) oci.Layer {
	kernel, guestDir, rootfs := materials.Kernel, materials.GuestDirectory, materials.RootFS
	t.Helper()
	var err error
	rootfs, err = filepath.EvalSymlinks(rootfs)
	if err != nil {
		t.Fatal(err)
	}
	rootfs, err = filepath.Abs(rootfs)
	if err != nil || rootfs == "/" {
		t.Fatalf("guest image test requires a dedicated rootfs, not the host root: %v", err)
	}
	root, err := os.Open(rootfs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = root.Close()
	}()
	for _, name := range []string{
		"usr/lib/systemd/systemd",
		"bin/sh",
		"bin/cat",
		"bin/stat",
		"bin/id",
		"bin/readlink",
		"bin/sync",
		"bin/dd",
		"bin/getfattr",
		"bin/getfacl",
	} {
		fd, err := unix.Openat2(int(root.Fd()), name, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
		})
		if err != nil {
			t.Fatalf("incomplete guest rootfs (%s): %v", name, err)
		}
		file := os.NewFile(uintptr(fd), name)
		info, err := file.Stat()
		_ = file.Close()
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
			t.Fatalf("guest rootfs requires an executable at %s", name)
		}
	}
	archive, err := os.CreateTemp(filepath.Dir(layout), "runtime-layer-*.tar")
	if err != nil {
		t.Fatal(err)
	}
	writer := tar.NewWriter(archive)
	seen := map[string]bool{}
	var directory func(string)
	header := func(h *tar.Header, data io.Reader) {
		h.Format = tar.FormatPAX
		if err := writer.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if data != nil {
			if _, err := io.Copy(writer, data); err != nil {
				t.Fatal(err)
			}
		}
	}
	directory = func(name string) {
		if name == "." || seen[name] {
			return
		}
		directory(path.Dir(name))
		seen[name] = true
		h := &tar.Header{
			Name:     name,
			Typeflag: tar.TypeDir,
			Mode:     0o755,
			ModTime:  time.Unix(0, 0),
		}
		if name == "home/sandbox" || name == "workspace" {
			h.Uid, h.Gid = 1000, 1000
		}
		if name == "tmp" {
			h.Mode = 0o1777
		}
		header(h, nil)
	}
	add := func(name string, h *tar.Header, data io.Reader) {
		directory(path.Dir(name))
		seen[name] = true
		h.Name = name
		header(h, data)
	}
	if err := filepath.Walk(rootfs, func(file string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		name, err := filepath.Rel(rootfs, file)
		if err != nil {
			return err
		}
		if info.IsDir() {
			directory(name)
			return nil
		}
		link := ""
		if info.Mode()&os.ModeSymlink != 0 {
			link, err = os.Readlink(file)
			if err != nil {
				return err
			}
		}
		h, err := tar.FileInfoHeader(info, link)
		if err != nil {
			return err
		}
		h.Uid, h.Gid, h.Uname, h.Gname = 0, 0, "", ""
		h.ModTime = time.Unix(0, 0)
		h.AccessTime, h.ChangeTime = time.Time{}, time.Time{}
		if !info.Mode().IsRegular() {
			add(name, h, nil)
			return nil
		}
		f, err := os.Open(file)
		if err != nil {
			return err
		}
		defer func() {
			_ = f.Close()
		}()
		add(name, h, f)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	text := func(name, value string, mode int64) {
		add(name, &tar.Header{
			Typeflag: tar.TypeReg,
			Mode:     mode,
			Size:     int64(len(value)),
			ModTime:  time.Unix(0, 0),
		}, strings.NewReader(value))
	}
	link := func(name, target string) {
		add(name, &tar.Header{
			Typeflag: tar.TypeSymlink,
			Mode:     0o777,
			Linkname: target,
			ModTime:  time.Unix(0, 0),
		}, nil)
	}
	for _, name := range []string{
		"dev",
		"proc",
		"sys",
		"run",
		"tmp",
		"var/lib",
		"var/log",
		"etc/systemd/system",
		"home/sandbox",
		"workspace",
		"usr/lib/systemd",
		"usr/local/libexec",
	} {
		directory(name)
	}
	addFile := func(name string, file *os.File) {
		defer func() {
			_ = file.Close()
		}()
		info, err := file.Stat()
		if err != nil {
			t.Fatal(err)
		}
		add(name, &tar.Header{
			Typeflag: tar.TypeReg,
			Mode:     0o755,
			Size:     info.Size(),
		}, file)
	}
	for _, executable := range []struct {
		name   string
		source string
	}{
		{"boot/vmlinux", kernel},
		{"boot/initramfs", filepath.Join(guestDir, "initramfs")},
		{"usr/local/libexec/sandbox-agent", filepath.Join(guestDir, "sandbox-agent")},
	} {
		file, err := os.Open(executable.source)
		if err != nil {
			t.Fatal(err)
		}
		addFile(executable.name, file)
	}
	fd, err := unix.Openat2(int(root.Fd()), "usr/lib/systemd/systemd", &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		t.Fatal(err)
	}
	addFile("usr/lib/systemd/systemd", os.NewFile(uintptr(fd), "systemd"))
	text("etc/os-release", "ID=sandbox-fixture\nNAME=Sandbox\n", 0o644)
	text("etc/passwd", "root:x:0:0:root:/root:/bin/sh\nsandbox:x:1000:1000:sandbox:/home/sandbox:/bin/sh\n", 0o644)
	text("etc/group", "root:x:0:\nsandbox:x:1000:\n", 0o644)
	text("etc/machine-id", "", 0o644)
	text("etc/resolv.conf", "", 0o644)
	unit, err := os.ReadFile(filepath.Join(harness.RepoRoot(t), "guest", "systemd", "sandbox-agent.service"))
	if err != nil {
		t.Fatal(err)
	}
	text("etc/systemd/system/sandbox-agent.service", string(unit), 0o644)
	text("usr/local/libexec/fixture-raw-protection", RawWriteChecks, 0o644)
	text("usr/local/libexec/fixture-agent-killer", agentKillerScript, 0o755)
	text(
		"etc/systemd/system/sandbox-agent.service.d/console.conf",
		"[Service]\nExecStartPre=/bin/sh /usr/local/libexec/fixture-raw-protection\nStandardOutput=tty\nStandardError=tty\nTTYPath=/dev/ttyS0\n",
		0o644,
	)
	text(
		"etc/systemd/system/fixture-agent-killer.service",
		"[Unit]\nDescription=SIGKILL sandbox-agent once workload/cgroup.freeze == 1\nDefaultDependencies=no\n\n[Service]\nType=oneshot\nExecStart=/bin/sh /usr/local/libexec/fixture-agent-killer\nStandardOutput=tty\nStandardError=tty\nTTYPath=/dev/ttyS0\n",
		0o644,
	)
	text(
		"etc/systemd/system/fixture-agent-killer.path",
		"[Unit]\nDescription=Watch for test trigger to SIGKILL sandbox-agent while workload is frozen\nDefaultDependencies=no\nAfter=sandbox-agent.service\n\n[Path]\nPathExists=/tmp/kill-sandbox-agent-when-frozen\nUnit=fixture-agent-killer.service\n\n[Install]\nWantedBy=fixture.target\n",
		0o644,
	)
	text(
		"etc/systemd/system/fixture.target",
		"[Unit]\nDescription=Guest filesystem fixture\nRequires=sandbox-agent.service\nAfter=sandbox-agent.service\nAllowIsolate=yes\n",
		0o644,
	)
	link("etc/systemd/system/default.target", "fixture.target")
	link("etc/systemd/system/sysinit.target.wants/sandbox-agent.service", "../sandbox-agent.service")
	link("etc/systemd/system/fixture.target.wants/fixture-agent-killer.path", "../fixture-agent-killer.path")
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(archive.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = f.Close()
	}()
	hash := sha256.New()
	size, err := io.Copy(hash, f)
	if err != nil {
		t.Fatal(err)
	}
	d := ocidigest.Digest("sha256:" + hex.EncodeToString(hash.Sum(nil)))
	blobDir := filepath.Join(layout, "blobs", "sha256")
	if err := os.MkdirAll(blobDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(archive.Name(), filepath.Join(blobDir, d.Encoded())); err != nil {
		t.Fatal(err)
	}
	return oci.Layer{
		Descriptor: v1.Descriptor{
			MediaType: v1.MediaTypeImageLayer,
			Digest:    d,
			Size:      size,
		},
		Diff: d,
	}
}

// MetadataLayers synthesizes two OCI layers containing hardlinks, symlinks,
// setid bits, POSIX ACLs, file capabilities, xattrs, whiteouts, and opaque dirs.
//
//nolint:staticcheck // Preserve binary capability and ACL bytes in the actual OCI fixture.
func MetadataLayers(t *testing.T, layout string) []oci.Layer {
	t.Helper()
	entry := func(name, value string) oci.TarEntry {
		e := oci.FileEntry(name, value)
		e.Header.Mode = 0o644
		return e
	}
	dir := func(name string) oci.TarEntry {
		e := oci.DirEntry(name)
		e.Header.Mode = 0o755
		return e
	}
	regular := entry("fixture/regular", "contents")
	regular.Header.Xattrs = map[string]string{
		"user.fixture": "retained",
	}
	setid := entry("fixture/setid", "setid")
	setid.Header.Mode = 0o6755
	capability := entry("fixture/capability", "capability")
	capability.Header.Xattrs = map[string]string{
		"security.capability": string([]byte{1, 0, 0, 2, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}),
	}
	acl := entry("fixture/acl", "acl")
	acl.Header.Xattrs = map[string]string{
		"system.posix_acl_access": string([]byte{
			2, 0, 0, 0, 1, 0, 6, 0, 255, 255, 255, 255, 2, 0, 4, 0, 232, 3, 0, 0, 4, 0,
			4, 0, 255, 255, 255, 255, 16, 0, 4, 0, 255, 255, 255, 255, 32, 0, 4, 0,
			255, 255, 255, 255,
		}),
	}
	link := entry("fixture/symbolic", "")
	link.Header.Typeflag, link.Header.Linkname, link.Header.Mode = tar.TypeSymlink, "regular", 0o777
	hard := oci.HardEntry("fixture/hard", "fixture/regular")
	hard.Header.Mode = 0o644
	base := oci.PutLayer(t, layout, []oci.TarEntry{
		dir("fixture"),
		regular,
		hard,
		link,
		setid,
		capability,
		acl,
		entry("fixture/removed", "remove"),
		entry("fixture/replaced", "bottom"),
		dir("fixture/opaque"),
		entry("fixture/opaque/old", "old"),
	}, true)
	top := oci.PutLayer(t, layout, []oci.TarEntry{
		dir("fixture"),
		entry("fixture/.wh.removed", ""),
		entry("fixture/replaced", "top"),
		dir("fixture/opaque"),
		entry("fixture/opaque/.wh..wh..opq", ""),
		entry("fixture/opaque/new", "new"),
	}, false)
	return []oci.Layer{base, top}
}
