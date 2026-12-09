//go:build guest_image

package guestimage_test

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/host/ch"
	"github.com/woxQAQ/silo/internal/host/erofs"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/test/harness/guestimage"
	"github.com/woxQAQ/silo/test/oci"
)

// TestGuestOCIFileViewAndCOW runs the pinned Cloud Hypervisor VMM and guest
// independently of the privileged host launcher and Silo daemon. It proves guest
// file views (xattr/ACL/caps/hardlinks), RPC, binary file roundtrip, and COW restore.
//
//nolint:staticcheck // Binary OCI xattrs intentionally use archive/tar's retained encoding.
func TestGuestOCIFileViewAndCOW(t *testing.T) {
	oci.RequireEROFS(t)
	hypervisor := guestimage.RequiredInput(t, "SANDBOX_GUEST_HYPERVISOR")
	kernel := guestimage.RequiredInput(t, "SANDBOX_GUEST_KERNEL")
	guestDir := guestimage.RequiredInput(t, "SANDBOX_GUEST_DIR")
	rootfs := guestimage.RequiredInput(t, "SANDBOX_GUEST_ROOTFS")
	artifacts := guestimage.RequiredInput(t, "SANDBOX_GUEST_IMAGE_ARTIFACTS")
	if err := os.MkdirAll(artifacts, 0o700); err != nil {
		t.Fatal(err)
	}
	run, err := os.MkdirTemp(artifacts, "guest-image-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("persistent guest image test artifacts: %s", run)
	version, err := exec.Command(hypervisor, "--version").CombinedOutput()
	versionText := strings.TrimSpace(string(version))
	if err != nil || (versionText != "cloud-hypervisor "+ch.CloudHypervisorVersion && !strings.Contains(versionText, ch.CloudHypervisorCommit)) {
		t.Fatalf("wrong pinned hypervisor: %s: %v", version, err)
	}
	guestimage.RunImageTool(t, "readelf", "-l", hypervisor)
	for _, executable := range []string{
		hypervisor,
		filepath.Join(guestDir, "sandbox-agent"),
		filepath.Join(guestDir, "sandbox-init"),
	} {
		for _, args := range [][]string{
			{"-l", executable},
			{"-d", executable},
		} {
			out := guestimage.RunImageTool(t, "readelf", args...)
			if bytes.Contains(out, []byte("INTERP")) || bytes.Contains(out, []byte("NEEDED")) {
				t.Fatalf("guest image fixture executable is not static: %s", executable)
			}
		}
	}
	layout := filepath.Join(run, "oci")
	if err := os.Mkdir(layout, 0o700); err != nil {
		t.Fatal(err)
	}
	base := guestimage.RuntimeLayer(t, layout, guestimage.Materials{
		Kernel:         kernel,
		GuestDirectory: guestDir,
		RootFS:         rootfs,
	})
	meta := guestimage.MetadataLayers(t, layout)
	cross := oci.HardEntry("fixture/cross-layer-hard", "fixture/regular")
	cross.Header.Mode = 0o644
	root := oci.DirEntry(".")
	root.Header.Uid, root.Header.Gid, root.Header.Mode = 0, 0, 0o755
	root.Header.ModTime = time.Unix(1700000001, 123456789)
	root.Header.Xattrs = map[string]string{
		"user.shared-root": "retained",
	}
	broaderEntries := []oci.TarEntry{
		root,
		cross,
		oci.FileEntry("fixture/implicit/deep/value", "implicit"),
		oci.FileEntry("fixture/duplicate", "old"),
		oci.FileEntry("fixture/duplicate", "last"),
	}
	for i := range broaderEntries {
		if broaderEntries[i].Header.Typeflag == tar.TypeReg {
			broaderEntries[i].Header.Mode = 0o644
		}
	}
	broader := oci.PutLayer(t, layout, broaderEntries, false)
	layers := append(append([]oci.Layer{base}, meta...), broader)

	for _, materialization := range []string{erofs.LayeredEROFSLayout, erofs.MergedOCIEROFSLayout} {
		t.Run(materialization, func(t *testing.T) {
			if materialization == erofs.MergedOCIEROFSLayout {
				oci.RequireMergedOCI(t)
			}
			dir := filepath.Join(run, materialization)
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			storeDir := filepath.Join(dir, "store")
			if err := os.Mkdir(storeDir, 0o700); err != nil {
				t.Fatal(err)
			}
			cp := harness.OpenBareControlPlane(t, storeDir)
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
			defer cancel()
			var image string
			if materialization == erofs.LayeredEROFSLayout {
				forwardEntries := []oci.TarEntry{
					oci.HardEntry("fixture/forward-a", "fixture/forward-b"),
					oci.HardEntry("fixture/forward-b", "fixture/forward-target"),
					oci.FileEntry("fixture/forward-target", "forward"),
				}
				for i := range forwardEntries {
					forwardEntries[i].Header.Mode = 0o644
				}
				forward := oci.PutLayer(t, layout, forwardEntries, false)
				image = oci.PutManifest(
					t,
					layout,
					"actual-systemd-forward",
					append(append([]oci.Layer{}, layers...), forward),
				)
			} else {
				directories := []oci.TarEntry{
					oci.DirEntry("fixture/implicit"),
					oci.DirEntry("fixture/implicit/deep"),
				}
				for i := range directories {
					directories[i].Header.Mode = 0o755
				}
				readable := oci.PutLayer(t, layout, directories, false)
				image = oci.PutManifest(
					t,
					layout,
					"actual-systemd-compat-parents",
					append(append([]oci.Layer{}, layers...), readable),
				)
			}
			manifest, err := cp.ImportOCI(ctx, erofs.ImageImportOptions{
				Layout:          layout,
				Digest:          image,
				Materialization: materialization,
				MaxBytes:        2 << 30,
				MaxFiles:        100000,
			})
			if err != nil {
				t.Fatal(err)
			}
			imageDir := filepath.Join(cp.StateDir, "images", image[7:])
			bindings, err := manifest.ReadOnlyBindings(imageDir)
			if err != nil {
				t.Fatal(err)
			}
			upper := filepath.Join(dir, "upper.raw")
			file, err := os.OpenFile(upper, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			if err = file.Truncate(256 << 20); err != nil {
				t.Fatal(err)
			}
			_ = file.Close()
			guestimage.RunImageTool(t, "mkfs.ext4", "-q", "-F", upper)
			vm := guestimage.StartVM(t, hypervisor, filepath.Join(dir, "source"))
			data, err := manifest.DataKernelParameter()
			if err != nil {
				t.Fatal(err)
			}
			disks := make([]map[string]any, 0, len(bindings)+1)
			for i, binding := range bindings {
				disks = append(disks, map[string]any{
					"id":         fmt.Sprintf("disk%d", i),
					"path":       binding.HostPath,
					"serial":     binding.Serial,
					"readonly":   true,
					"image_type": "Raw",
					"num_queues": 1,
					"queue_size": 128,
				})
			}
			disks = append(disks, map[string]any{
				"id":         "upper",
				"path":       upper,
				"serial":     "sandbox-write",
				"readonly":   false,
				"image_type": "Raw",
				"num_queues": 1,
				"queue_size": 128,
			})
			vm.API(t, "vm.create", map[string]any{
				"cpus": map[string]any{
					"boot_vcpus": 1,
					"max_vcpus":  1,
				},
				"memory": map[string]any{
					"size":      512 << 20,
					"shared":    false,
					"hugepages": false,
					"mergeable": false,
				},
				"payload": map[string]any{
					"kernel":    filepath.Join(imageDir, "kernel"),
					"initramfs": filepath.Join(imageDir, "initramfs"),
					"cmdline":   "console=ttyS0 panic=-1 reboot=k sandbox.lower_serial=sandbox-root sandbox.upper_serial=sandbox-write " + data,
				},
				"disks": disks,
				"vsock": map[string]any{
					"id":     "vsock0",
					"cid":    3,
					"socket": vm.Vsock,
				},
				"console": map[string]any{
					"mode": "Null",
				},
				"serial": map[string]any{
					"mode": "File",
					"file": filepath.Join(vm.Dir, "serial.log"),
				},
			})
			vm.API(t, "vm.boot", nil)
			vm.Ready(t, ctx, false)
			vm.RPC(t, guestimage.Request{
				Port:   2046,
				Method: "activate",
				Params: map[string]any{
					"sandbox_id":     "fixture",
					"network":        "none",
					"env":            map[string]any{},
					"reset_identity": true,
					"hostname":       "fixture",
				},
			})
			fileViewChecks := guestimage.FileViewChecks
			if materialization == erofs.LayeredEROFSLayout {
				fileViewChecks += `
[ "$(cat /fixture/forward-a)" = forward ]
[ "$(stat -c %i /fixture/forward-a)" = "$(stat -c %i /fixture/forward-b)" ]
[ "$(stat -c %i /fixture/forward-a)" = "$(stat -c %i /fixture/forward-target)" ]
`
			}
			vm.Exec(t, fileViewChecks)
			vm.FileRoundtrip(t)
			vm.Exec(t, "printf 'original' > /workspace/branch; sync")
			capture := vm.Capture(t, upper, "first")
			clone := guestimage.RestoreVM(t, hypervisor, filepath.Join(dir, "clone"), capture)
			clone.Ready(t, ctx, true)
			if err := os.RemoveAll(capture); err != nil {
				t.Fatal(err)
			}
			clone.Exec(t, "test \"$(cat /workspace/branch)\" = original; printf 'clone' > /workspace/branch; sync")
			vm.Exec(t, "test \"$(cat /workspace/branch)\" = original; printf 'source' > /workspace/branch; sync")
			second := clone.Capture(t, filepath.Join(clone.Dir, "upper.raw"), "second")
			clone.Stop()
			vm.Stop()
			grandchild := guestimage.RestoreVM(t, hypervisor, filepath.Join(dir, "grandchild"), second)
			grandchild.Ready(t, ctx, true)
			grandchild.Exec(t, "test \"$(cat /workspace/branch)\" = clone")
			grandchild.Exec(t, fileViewChecks)
			t.Log("PASS actual OCI -> EROFS -> initramfs -> systemd -> vsock file view; COW clone, independent disks and COW resnapshot")
		})
	}
}
