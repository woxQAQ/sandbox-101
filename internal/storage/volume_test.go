package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestCrossDeviceClonePreservesHoles(t *testing.T) {
	src, err := os.CreateTemp("/dev/shm", "silo-disk-")
	if err != nil {
		t.Skipf("tmpfs unavailable: %v", err)
	}
	defer os.Remove(src.Name())
	defer src.Close()
	dest := filepath.Join(t.TempDir(), "disk")
	var from, to unix.Stat_t
	if err := unix.Stat(src.Name(), &from); err != nil {
		t.Fatal(err)
	}
	if err := unix.Stat(filepath.Dir(dest), &to); err != nil {
		t.Fatal(err)
	}
	if from.Dev == to.Dev {
		t.Skip("need two filesystems to force EXDEV")
	}
	want := make([]byte, 8<<20)
	for _, offset := range []int{4095, 5<<20 + 17} {
		data := bytes.Repeat([]byte{0xab}, 150001)
		copy(want[offset:], data)
		if _, err := src.WriteAt(data, int64(offset)); err != nil {
			t.Fatal(err)
		}
	}
	if err := src.Truncate(int64(len(want))); err != nil {
		t.Fatal(err)
	}
	reflink, err := cloneFile(t.Context(), src.Name(), dest)
	if err != nil || reflink {
		t.Fatalf("cross-device clone: reflink=%v err=%v", reflink, err)
	}
	if err := unix.Stat(dest, &to); err != nil {
		t.Fatal(err)
	}
	if to.Blocks*512 >= to.Size/2 {
		t.Fatalf("holes materialized: %d blocks for %d bytes", to.Blocks, to.Size)
	}
	assertVolumeContents(t, dest, want)
}

func assertVolumeContents(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("unexpected disk contents at %s (size=%d, err=%v)", path, len(got), err)
	}
}

func TestWritableVolumeIsolation(t *testing.T) {
	m, err := NewHostManager(Config{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	dir, err := m.Layout().SnapshotDir("sealed")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(dir, "writable.ext4")
	original := []byte("sealed disk")
	if err := os.WriteFile(source, original, 0o400); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := m.CloneSnapshotVolume(ctx, "parent", "sealed"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled clone: %v", err)
	}
	parent, err := m.CloneSnapshotVolume(t.Context(), "parent", "sealed")
	if err != nil || parent.BackingDir != "" {
		t.Fatalf("snapshot clone: vol=%+v err=%v", parent, err)
	}
	child, err := m.CloneInstanceVolume(t.Context(), "child", "parent")
	if err != nil {
		t.Fatal(err)
	}
	backing, err := os.Stat(child.BackingDir)
	if err != nil || !backing.IsDir() || backing.Mode().Perm() != 0o700 {
		t.Fatalf("missing private fork backing dir: %v %v", backing, err)
	}
	if err := os.WriteFile(parent.DiskPath, []byte("parent writes"), 0o600); err != nil {
		t.Fatal(err)
	}
	assertVolumeContents(t, child.DiskPath, original)
	info, err := os.Stat(child.DiskPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("child disk must be private and writable: %v %v", info, err)
	}
	if err := os.WriteFile(child.DiskPath, []byte("child writes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CloneSnapshotVolume(t.Context(), "child", "sealed"); err == nil {
		t.Fatal("reused an existing instance")
	}
	assertVolumeContents(t, child.DiskPath, []byte("child writes"))
	assertVolumeContents(t, parent.DiskPath, []byte("parent writes"))
	assertVolumeContents(t, source, original)
}

func TestVolumeSourceConfinement(t *testing.T) {
	m, err := NewHostManager(Config{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	layout := m.Layout()
	instDir, err := layout.InstanceDir("parent")
	if err != nil {
		t.Fatal(err)
	}
	snapDir, err := layout.SnapshotDir("sealed")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{instDir, snapDir} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	outside := filepath.Join(t.TempDir(), "writable.img")
	if err := os.WriteFile(outside, []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(instDir, "writable.img")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(snapDir, "writable.ext4")); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "../outside", "parent/sub", "parent"} {
		if _, err := m.CloneInstanceVolume(t.Context(), "child", bad); err == nil {
			t.Fatalf("cloned invalid instance source %q", bad)
		}
	}
	for _, bad := range []string{"", "../outside", "sealed/sub", "sealed"} {
		if _, err := m.CloneSnapshotVolume(t.Context(), "child", bad); err == nil {
			t.Fatalf("cloned invalid snapshot source %q", bad)
		}
	}
	entries, err := os.ReadDir(layout.StagingDir())
	if err != nil || len(entries) != 0 {
		t.Fatalf("staging after rejection: %v %v", entries, err)
	}
}

func TestPrepareWritableExt4(t *testing.T) {
	if _, err := exec.LookPath("mkfs.ext4"); err != nil {
		t.Skip(err)
	}
	m, err := NewHostManager(Config{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := m.PrepareWritableVolume(ctx, "cold", 32); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled preparation: %v", err)
	}
	disk, err := m.PrepareWritableVolume(t.Context(), "cold", 32)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(disk.DiskPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() != 32<<20 || disk.SizeBytes != uint64(info.Size()) || info.Mode().Perm() != 0o600 {
		t.Fatalf("unexpected cold disk: %+v %v %v", disk, info, err)
	}
	var magic [2]byte
	if _, err := f.ReadAt(magic[:], 1024+0x38); err != nil || magic != [2]byte{0x53, 0xef} {
		t.Fatalf("missing ext superblock: %x %v", magic, err)
	}
}
