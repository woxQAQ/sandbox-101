package runtime

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/types"
)

func snapshotFixture(t *testing.T) (*CloudHypervisorManager, RestoreRequest, map[string]any) {
	t.Helper()
	m := &CloudHypervisorManager{
		cfg: Config{
			ConsoleMode: ConsoleModeNull,
		},
	}
	req := RestoreRequest{
		InstanceID: "restore-test",
		RestoreDir: t.TempDir(),
		Shape: types.Shape{
			VCPUs:     2,
			MemoryMiB: 64,
			DiskMiB:   128,
		},
		Boot: ImageBootSpec{
			KernelPath:       "/host/kernel",
			InitramfsPath:    "/host/initramfs",
			RootEROFSPath:    "/host/root",
			WritableDiskPath: "/host/upper",
			DataLayerPaths:   []string{"/host/a", "/host/b"},
		},
	}
	config, err := m.vmConfig(StartRequest{
		Shape: req.Shape,
		Boot:  req.Boot,
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]any
	if err := json.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string][]byte{
		"config.json":   data,
		"state.json":    []byte("{}"),
		"memory-ranges": nil,
	} {
		if err := os.WriteFile(filepath.Join(req.RestoreDir, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Truncate(filepath.Join(req.RestoreDir, "memory-ranges"), int64(req.Shape.MemoryMiB)<<20); err != nil {
		t.Fatal(err)
	}
	if err := m.validateRestore(req); err != nil {
		t.Fatal(err)
	}
	return m, req, wire
}

func TestJailedBootTopology(t *testing.T) {
	_, _, config := snapshotFixture(t)
	payload := config["payload"].(map[string]any)
	cmdline := payload["cmdline"].(string)
	vsock := config["vsock"].(map[string]any)
	if config["net"] != nil || vsock["socket"] != "/run/vsock" || vsock["cid"] != float64(3) {
		t.Fatal("guest must have only the jailed vsock network transport")
	}
	args := make(map[string]string)
	for arg := range strings.FieldsSeq(cmdline) {
		key, value, _ := strings.Cut(arg, "=")
		args[key] = value
		if key == "ip" || key == "sandbox.dns" {
			t.Fatal("L3 configuration leaked into guest boot")
		}
	}
	disks := config["disks"].([]any)
	paths := []string{
		"/images/root.erofs",
		"/images/data-0.erofs",
		"/images/data-1.erofs",
		"/disks/upper.raw",
	}
	if len(disks) != len(paths) {
		t.Fatal("missing or extra disk")
	}
	var serials []string
	for i, entry := range disks {
		disk := entry.(map[string]any)
		if disk["path"] != paths[i] || disk["readonly"] != (i != 3) || disk["image_type"] != "Raw" {
			t.Fatalf("invalid disk %d: %v", i, disk)
		}
		serials = append(serials, disk["serial"].(string))
	}
	if serials[0] != RootDiskSerial || serials[3] != WritableDiskSerial {
		t.Fatal("invalid guest disk roles")
	}
	if args["sandbox.lower_serial"] != serials[0] || args["sandbox.upper_serial"] != serials[3] ||
		args["sandbox.data_serials"] != strings.Join(serials[1:3], ",") {
		t.Fatalf("guest layer order disagrees with disks: %q", cmdline)
	}
}

func TestRestoreRejectsTopologyChanges(t *testing.T) {
	for _, tc := range []struct {
		section string
		key     string
		value   any
	}{
		{"", "net", []any{
			map[string]any{
				"tap": "tap0",
			},
		}},
		{"", "generic_vhost_user", []any{
			map[string]any{
				"socket": "/run/io",
			},
		}},
		{"", "fs", []any{
			map[string]any{
				"tag": "host",
			},
		}},
		{"", "watchdog", true},
		{"cpus", "max_vcpus", 4},
		{"cpus", "profile", map[string]any{
			"File": "/run/profile",
		}},
		{"memory", "shared", true},
		{"memory", "hotplug_size", 2 << 20},
		{"memory", "zones", []any{
			map[string]any{
				"file": "/run/mem",
			},
		}},
		{"memory", "hugepages", true},
		{"payload", "cmdline", "ip=dhcp"},
		{"payload", "firmware", "/run/firmware"},
		{"rng", "src", "/run/secret"},
		{"console", "socket", "/run/console"},
		{"serial", "mode", "Tty"},
		{"vsock", "socket", "/run/other"},
		{"vsock", "cid", 4},
		{"disk", "readonly", false},
		{"disk", "serial", WritableDiskSerial},
		{"disk", "path", "/disks/upper.raw"},
		{"disk", "image_type", "Qcow2"},
		{"disk", "backing_files", true},
		{"disk", "vhost_socket", "/run/io"},
	} {
		t.Run(tc.section+"/"+tc.key, func(t *testing.T) {
			m, req, config := snapshotFixture(t)
			section := config
			switch tc.section {
			case "disk":
				section = config["disks"].([]any)[1].(map[string]any)
			case "":
			default:
				section = config[tc.section].(map[string]any)
			}
			section[tc.key] = tc.value
			data, err := json.Marshal(config)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(req.RestoreDir, "config.json"), data, 0o600); err != nil {
				t.Fatal(err)
			}
			_, err = m.RestoreInstance(t.Context(), req)
			var domain *types.DomainError
			if !errors.As(err, &domain) || domain.Code != types.ErrCodeIncompatible {
				t.Fatalf("expected incompatible snapshot, got %v", err)
			}
		})
	}
}

func TestRestoreRequiresUnambiguousConfig(t *testing.T) {
	m, req, _ := snapshotFixture(t)
	path := filepath.Join(req.RestoreDir, "config.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"duplicate": `{"serial":{"mode":"Tty"},` + string(data[1:]),
		"trailing":  string(data) + "{}",
		"truncated": string(data[:len(data)-1]),
	} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if m.validateRestore(req) == nil {
			t.Errorf("accepted %s config", name)
		}
	}
}

func TestRestoreRequiresRegularSnapshotFiles(t *testing.T) {
	for _, name := range []string{"config.json", "state.json", "memory-ranges"} {
		t.Run(name, func(t *testing.T) {
			m, req, _ := snapshotFixture(t)
			path := filepath.Join(req.RestoreDir, name)
			if err := os.Rename(path, path+".saved"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(path+".saved", path); err != nil {
				t.Fatal(err)
			}
			if m.validateRestore(req) == nil {
				t.Fatal("followed snapshot symlink")
			}
		})
	}
	m, req, _ := snapshotFixture(t)
	for _, size := range []int64{1, int64(os.Getpagesize()), 65 << 20} {
		if err := os.Truncate(filepath.Join(req.RestoreDir, "memory-ranges"), size); err != nil {
			t.Fatal(err)
		}
		if m.validateRestore(req) == nil {
			t.Fatalf("accepted %d bytes of guest memory", size)
		}
	}
}

func memoryFixture(t *testing.T) string {
	t.Helper()
	// Use tmpfs because Btrfs subvolumes can report different device
	// numbers in fstat and /proc/maps for the same inode.
	dir, err := os.MkdirTemp("/dev/shm", "silo-cow-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	return dir
}

func TestCOWBackingAndProcessIdentity(t *testing.T) {
	page := os.Getpagesize()
	dir := memoryFixture(t)
	path := filepath.Join(dir, "memory-ranges")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = f.Close()
	}()
	if err := f.Truncate(int64(2 * page)); err != nil {
		t.Fatal(err)
	}
	start, err := processStart(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	r := InstanceReceipt{
		PID:       os.Getpid(),
		StartTime: start,
	}
	mapPage := func(t *testing.T, offset, prot, flags int) {
		t.Helper()
		data, err := unix.Mmap(int(f.Fd()), int64(offset), page, prot, flags)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := unix.Munmap(data); err != nil {
				t.Error(err)
			}
		})
	}
	rw := unix.PROT_READ | unix.PROT_WRITE
	mapPage(t, 0, rw, unix.MAP_PRIVATE)
	if verifyCOW(r, dir) == nil {
		t.Fatal("accepted partial coverage")
	}
	for _, tc := range []struct {
		name   string
		offset int
		prot   int
		flags  int
	}{
		{"overlap", 0, rw, unix.MAP_PRIVATE},
		{"shared", page, rw, unix.MAP_SHARED},
		{"readonly", page, unix.PROT_READ, unix.MAP_PRIVATE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mapPage(t, tc.offset, tc.prot, tc.flags)
			if verifyCOW(r, dir) == nil {
				t.Fatal("accepted invalid second mapping")
			}
		})
	}
	mapPage(t, page, rw, unix.MAP_PRIVATE)
	if err := verifyCOW(r, dir); err != nil {
		t.Fatal(err)
	}
	stale := r
	stale.StartTime++
	if verifyCOW(stale, dir) == nil {
		t.Fatal("accepted stale PID identity")
	}
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, make([]byte, 2*page), 0o600); err != nil {
		t.Fatal(err)
	}
	if verifyCOW(r, dir) == nil {
		t.Fatal("accepted replacement inode")
	}
}
