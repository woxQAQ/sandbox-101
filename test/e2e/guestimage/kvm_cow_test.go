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
			verifyWorkloadFreezerTopology(t, vm)
			vm.FileRoundtrip(t)
			vm.Exec(t, "printf 'original' > /workspace/branch; sync")
			capture := vm.Capture(t, upper, "first")
			clone := guestimage.RestoreVM(t, hypervisor, filepath.Join(dir, "clone"), capture)
			clone.Ready(t, ctx, true)
			verifyRestoredFrozenThenRelease(t, clone, "clone-branch")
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
			verifyRestoredFrozenThenRelease(t, grandchild, "grandchild-branch")
			grandchild.Exec(t, "test \"$(cat /workspace/branch)\" = clone")
			grandchild.Exec(t, fileViewChecks)
			verifyPrepareTemplateDrain(t, grandchild)
			verifyAgentRestartWhileFrozen(t, ctx, grandchild)
			t.Log("PASS actual OCI -> EROFS -> initramfs -> systemd -> vsock file view; cgroup v2 freezer topology, COW clone, independent disks, prepare_template drain, COW resnapshot, and systemd Restart=on-failure while frozen")
		})
	}
}

func verifyWorkloadFreezerTopology(t *testing.T, vm *guestimage.GuestVM) {
	t.Helper()
	vm.Exec(t, `set -eux
export PATH=/bin
[ "$(id -u)" = 1000 ]
self_cg=$(cat /proc/self/cgroup)
case "$self_cg" in
  0::*/sandbox-agent.service/workload) ;;
  *) printf 'unexpected workload cgroup: %s\n' "$self_cg" >&2; exit 1 ;;
esac
unit_rel=${self_cg#0::}
unit_rel=${unit_rel%/workload}
unit_dir="/sys/fs/cgroup${unit_rel}"
if IFS= read -r leaked < "$unit_dir/cgroup.procs"; then
  printf 'parent unit cgroup has internal process: %s\n' "$leaked" >&2
  exit 1
fi
agent_found=0
for comm in /proc/[0-9]*/comm; do
  if [ "$(cat "$comm" 2>/dev/null || true)" = "sandbox-agent" ]; then
    pid_dir=${comm%/comm}
    agent_cg=$(cat "$pid_dir/cgroup")
    case "$agent_cg" in
      0::"${unit_rel}/agent") agent_found=1 ;;
      *) printf 'unexpected agent cgroup: %s\n' "$agent_cg" >&2; exit 1 ;;
    esac
  fi
done
[ "$agent_found" = 1 ]
setsid /bin/sh -c 'sleep 30 & printf "%s\n" "$!" > /tmp/setsid-child.pid' </dev/null >/dev/null 2>&1
i=0
while [ ! -s /tmp/setsid-child.pid ] && [ "$i" -lt 50 ]; do sleep 0.05; i=$((i + 1)); done
child_pid=$(cat /tmp/setsid-child.pid)
child_cg=$(cat "/proc/${child_pid}/cgroup")
[ "$child_cg" = "$self_cg" ]
kill -9 "$child_pid" 2>/dev/null || true
if printf '%s\n' "$$" > "$unit_dir/workload/cgroup.procs" 2>/dev/null; then exit 1; fi
if printf '0\n' > "$unit_dir/workload/cgroup.freeze" 2>/dev/null; then exit 1; fi
if printf '%s\n' "$$" > "$unit_dir/agent/cgroup.procs" 2>/dev/null; then exit 1; fi
printf 'guest-cgroup-v2-freezer-topology-ok\n'
`)
	// Verify session_create places interactive shells into .../workload too.
	sessParams, _ := vm.RPC(t, guestimage.Request{
		Port:   2048,
		Method: "session_create",
		Params: map[string]any{},
	})
	sessID, _ := sessParams["session_id"].(string)
	if sessID == "" {
		t.Fatalf("session_create did not return session_id: %+v", sessParams)
	}
	_, sessOut := vm.RPC(t, guestimage.Request{
		Port:   2048,
		Method: "exec",
		Params: map[string]any{
			"session_id": sessID,
			"command":    "cat /proc/self/cgroup",
		},
	})
	if !strings.HasSuffix(strings.TrimSpace(sessOut), "/sandbox-agent.service/workload") {
		t.Fatalf("session_create shell escaped workload cgroup: %q", sessOut)
	}
	vm.RPC(t, guestimage.Request{
		Port:   2048,
		Method: "session_rm",
		Params: map[string]any{
			"session_id": sessID,
		},
	})
	// Workload portal must reject freeze/thaw with unauthorized.
	for _, method := range []string{"freeze", "thaw"} {
		errParams, _, errMsg := vm.TryRPC(t, guestimage.Request{
			Port:   2048,
			Method: method,
			Params: map[string]any{},
		})
		if errMsg == "" || errParams["error_code"] != "unauthorized" {
			t.Fatalf("workload portal %s returned code=%v err=%q, want unauthorized", method, errParams["error_code"], errMsg)
		}
	}
}

func verifyRestoredFrozenThenRelease(t *testing.T, vm *guestimage.GuestVM, sandboxID string) {
	t.Helper()
	errParams, _, errMsg := vm.TryRPC(t, guestimage.Request{
		Port:   2048,
		Method: "exec",
		Params: map[string]any{
			"command": "true",
		},
	})
	if errMsg == "" || errParams["error_code"] != "quiesced" {
		t.Fatalf("restored frozen VM exec returned code=%v err=%q, want quiesced", errParams["error_code"], errMsg)
	}
	actParams, _ := vm.RPC(t, guestimage.Request{
		Port:   2046,
		Method: "activate",
		Params: map[string]any{
			"sandbox_id":     sandboxID,
			"network":        "none",
			"env":            map[string]any{},
			"reset_identity": true,
			"hostname":       sandboxID,
			"keep_frozen":    true,
		},
	})
	if frozen, ok := actParams["frozen"].(bool); !ok || !frozen {
		t.Fatalf("activate(keep_frozen=true) did not keep guest frozen: %+v", actParams)
	}
	freezeGen, ok := actParams["freeze_gen"].(float64)
	if !ok || freezeGen <= 0 {
		t.Fatalf("activate(keep_frozen=true) missing freeze_gen: %+v", actParams)
	}
	errParams, _, errMsg = vm.TryRPC(t, guestimage.Request{
		Port:   2048,
		Method: "exec",
		Params: map[string]any{
			"command": "true",
		},
	})
	if errMsg == "" || errParams["error_code"] != "quiesced" {
		t.Fatalf("frozen VM exec after activate(keep_frozen=true) returned code=%v err=%q, want quiesced", errParams["error_code"], errMsg)
	}
	vm.ThawReclaim(t, uint64(freezeGen))
}

func verifyPrepareTemplateDrain(t *testing.T, vm *guestimage.GuestVM) {
	t.Helper()
	started, _ := vm.RPC(t, guestimage.Request{
		Port:   2048,
		Method: "exec",
		Params: map[string]any{
			"detach":  true,
			"command": `i=0; while [ "$i" -lt 200 ]; do printf 'burst-line-%04d\n' "$i"; i=$((i + 1)); done; sleep 30`,
		},
	})
	pid, ok := started["process_id"].(string)
	if !ok || pid == "" {
		t.Fatalf("detached exec missing process_id: %+v", started)
	}
	time.Sleep(150 * time.Millisecond)
	prep, _ := vm.RPC(t, guestimage.Request{
		Port:   2046,
		Method: "prepare_template",
		Params: map[string]any{},
	})
	if frozen, ok := prep["frozen"].(bool); !ok || !frozen {
		t.Fatalf("prepare_template did not return frozen=true: %+v", prep)
	}
	actParams, _ := vm.RPC(t, guestimage.Request{
		Port:   2046,
		Method: "activate",
		Params: map[string]any{
			"sandbox_id":     "post-template",
			"network":        "none",
			"env":            map[string]any{},
			"reset_identity": true,
			"hostname":       "post-template",
			"keep_frozen":    true,
		},
	})
	freezeGen, ok := actParams["freeze_gen"].(float64)
	if !ok || freezeGen <= 0 {
		t.Fatalf("activate(keep_frozen=true) after prepare_template missing freeze_gen: %+v", actParams)
	}
	vm.ThawReclaim(t, uint64(freezeGen))
	_, readOut := vm.RPC(t, guestimage.Request{
		Port:   2048,
		Method: "proc_logs",
		Params: map[string]any{
			"process_id": pid,
			"follow":     false,
		},
	})
	if strings.Contains(readOut, "burst-line-") {
		t.Fatalf("prepare_template leaked pre-freeze burst output into ring: %q", readOut)
	}
}

func awaitRestartedFrozenPing(t *testing.T, ctx context.Context, vm *guestimage.GuestVM) map[string]any {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for {
		params, err := vm.ProbeControlPing(ctx)
		if err == nil {
			opID, _ := params["op_id"].(string)
			state, _ := params["state"].(string)
			if opID == "agent-restart-recovered" {
				return params
			}
			if state == "running" && opID == "" {
				t.Fatalf("sandbox-agent restarted into running state instead of recovering kernel freeze: %+v", params)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for systemd Restart=on-failure recovery ping (last=%+v err=%v)", params, err)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func assertRebindRecovery(t *testing.T, vm *guestimage.GuestVM) {
	t.Helper()
	errParams, _, errMsg := vm.TryRPC(t, guestimage.Request{
		Port:   2048,
		Method: "exec",
		Params: map[string]any{
			"command": "true",
		},
	})
	if errMsg == "" || errParams["error_code"] != "quiesced" {
		t.Fatalf("workload exec after frozen agent restart returned code=%v err=%q, want quiesced", errParams["error_code"], errMsg)
	}
	errParams, _, errMsg = vm.TryRPC(t, guestimage.Request{
		Port:   2046,
		Method: "activate",
		Params: map[string]any{
			"sandbox_id":  "rebound",
			"network":     "none",
			"env":         map[string]any{},
			"keep_frozen": false,
		},
	})
	if errMsg == "" || errParams["error_code"] != "conflict" {
		t.Fatalf("activate(keep_frozen=false) while frozen returned code=%v err=%q, want conflict", errParams["error_code"], errMsg)
	}
	actParams, _ := vm.RPC(t, guestimage.Request{
		Port:   2046,
		Method: "activate",
		Params: map[string]any{
			"sandbox_id":  "rebound",
			"network":     "none",
			"env":         map[string]any{},
			"keep_frozen": true,
		},
	})
	if actParams["frozen"] != true || actParams["freeze_gen"] != float64(1) {
		t.Fatalf("rebind activate(keep_frozen=true) unexpected params: %+v", actParams)
	}
	vm.ThawReclaim(t, 1)
	infoParams, _ := vm.RPC(t, guestimage.Request{
		Port:   2048,
		Method: "info",
		Params: map[string]any{},
	})
	if infoParams["active"] != true || infoParams["quiesced"] != false || infoParams["frozen"] != false {
		t.Fatalf("post-reclaim workload info unexpected: %+v", infoParams)
	}
}

func verifyAgentRestartWhileFrozen(t *testing.T, ctx context.Context, vm *guestimage.GuestVM) {
	t.Helper()
	vm.Exec(t, "rm -f /tmp/frozen-workload.pid")
	vm.RPC(t, guestimage.Request{
		Port:   2048,
		Method: "exec",
		Params: map[string]any{
			"detach":  true,
			"command": `sh -c 'printf "%s\n" "$$" > /tmp/frozen-workload.pid; exec sleep 60'`,
		},
	})
	vm.Exec(t, "i=0; while [ ! -s /tmp/frozen-workload.pid ] && [ \"$i\" -lt 50 ]; do sleep 0.05; i=$((i + 1)); done; [ -s /tmp/frozen-workload.pid ]; touch /tmp/kill-sandbox-agent-when-frozen")
	freezeParams, _ := vm.RPC(t, guestimage.Request{
		Port:   2046,
		Method: "freeze",
		Params: map[string]any{
			"op_id": "restart-freeze",
		},
	})
	if frozen, _ := freezeParams["frozen"].(bool); !frozen {
		t.Fatalf("freeze before SIGKILL did not report frozen=true: %+v", freezeParams)
	}
	if gen, _ := freezeParams["freeze_gen"].(float64); gen <= 0 {
		t.Fatalf("freeze before SIGKILL missing positive freeze_gen: %+v", freezeParams)
	}
	pingParams := awaitRestartedFrozenPing(t, ctx, vm)
	if pingParams["state"] != "frozen" || pingParams["frozen"] != true || pingParams["freeze_gen"] != float64(1) {
		t.Fatalf("unexpected restarted ping params: %+v", pingParams)
	}
	assertRebindRecovery(t, vm)
	assertRestartedAgentAndWorkload(t, vm)
}

func assertRestartedAgentAndWorkload(t *testing.T, vm *guestimage.GuestVM) {
	t.Helper()
	vm.Exec(t, `set -eu
old_pid=$(cat /tmp/killed-agent.pid)
wl_pid=$(cat /tmp/frozen-workload.pid)
case "$old_pid" in ""|*[!0-9]*) exit 1 ;; esac
case "$wl_pid" in ""|*[!0-9]*) exit 1 ;; esac
self_cg=$(cat /proc/self/cgroup)
case "$self_cg" in 0::*/sandbox-agent.service/workload) ;; *) exit 1 ;; esac
unit_rel=${self_cg#0::}
unit_rel=${unit_rel%/workload}
new_pid=""
for comm in /proc/[0-9]*/comm; do
  if [ "$(cat "$comm" 2>/dev/null || true)" = "sandbox-agent" ]; then
    pid_dir=${comm%/comm}
    if [ "$(cat "$pid_dir/cgroup")" = "0::${unit_rel}/agent" ]; then
      new_pid=${pid_dir#/proc/}
      break
    fi
  fi
done
[ -n "$new_pid" ] && [ "$new_pid" != "$old_pid" ]
kill -0 "$wl_pid"
[ "$(cat "/proc/${wl_pid}/cgroup")" = "0::${unit_rel}/workload" ]
kill -9 "$wl_pid" 2>/dev/null || true
rm -f /tmp/frozen-workload.pid
printf 'restarted sandbox-agent old_pid=%s new_pid=%s preserved wl_pid=%s\n' "$old_pid" "$new_pid" "$wl_pid"`)
}
