//go:build linux && guest_image

package guestimage_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/test/harness"
	"github.com/woxQAQ/haven/test/harness/guestimage"
	"github.com/woxQAQ/haven/test/oci"
)

// TestGuestRootfsOCI exercises OCI materialization and extraction of a guest
// userspace layout (both layered-erofs-v1 and merged-oci-erofs-v1) without
// booting a VM or consulting a package database.
func TestGuestRootfsOCI(t *testing.T) {
	oci.RequireEROFS(t)
	for _, materialization := range []string{
		erofs.LayeredEROFSLayout,
		erofs.MergedOCIEROFSLayout,
	} {
		t.Run(materialization, func(t *testing.T) {
			if materialization == erofs.MergedOCIEROFSLayout {
				oci.RequireMergedOCI(t)
			}
			rootfs, guestDir, layout := t.TempDir(), t.TempDir(), t.TempDir()
			payload := "self-contained-runtime"
			target := "packages/runtime/executable"
			if err := os.MkdirAll(filepath.Join(rootfs, "packages/runtime"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(rootfs, target), []byte(payload), 0o755); err != nil {
				t.Fatal(err)
			}
			// Absolute links must resolve in the guest, not against the host.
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
				file := filepath.Join(rootfs, name)
				if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("/"+target, file); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range []string{
				"kernel",
				"initramfs",
				"sandbox-agent",
			} {
				if err := os.WriteFile(filepath.Join(guestDir, name), []byte("fixture-"+name), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			layer := guestimage.RuntimeLayer(t, layout, guestimage.Materials{
				Kernel:         filepath.Join(guestDir, "kernel"),
				GuestDirectory: guestDir,
				RootFS:         rootfs,
			})
			image := oci.PutManifest(t, layout, "provider-independent-runtime", []oci.Layer{
				layer,
			})
			cp := harness.OpenBareControlPlane(t, "")
			m, err := cp.ImportOCI(context.Background(), erofs.ImageImportOptions{
				Layout:          layout,
				Digest:          image,
				Materialization: materialization,
				MaxBytes:        4 << 20,
				MaxFiles:        1000,
			})
			if err != nil {
				t.Fatal(err)
			}
			tree := oci.Extract(t, cp.StateDir, m)
			for name, expected := range map[string]string{
				target:                            payload,
				"usr/lib/systemd/systemd":         payload,
				"boot/vmlinux":                    "fixture-kernel",
				"boot/initramfs":                  "fixture-initramfs",
				"usr/local/libexec/sandbox-agent": "fixture-sandbox-agent",
			} {
				data, err := os.ReadFile(filepath.Join(tree, name))
				if err != nil || string(data) != expected {
					t.Fatalf("materialized runtime %s: %q: %v", name, data, err)
				}
			}
			link, err := os.Readlink(filepath.Join(tree, "bin/sh"))
			if err != nil || link != "/"+target {
				t.Fatalf("guest absolute symlink changed: %q: %v", link, err)
			}
		})
	}
}
