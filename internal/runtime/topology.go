package runtime

import (
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"

	"golang.org/x/sys/unix"
)

func dataDiskPath(i int) string {
	return fmt.Sprintf("/images/data-%d.erofs", i)
}

// v55 snapshots serialize the effective config, including serde defaults.
// Pin those defaults and device IDs so creation and restore have one allowlist.
func rawDisk(path, serial string, readonly bool) map[string]any {
	return map[string]any{
		"path":             path,
		"serial":           serial,
		"id":               serial,
		"readonly":         readonly,
		"image_type":       "Raw",
		"backing_files":    false,
		"vhost_user":       false,
		"direct":           false,
		"sparse":           true,
		"lock_granularity": "ByteRange",
		"num_queues":       1,
		"queue_size":       128,
		"pci_segment":      0,
		"disable_io_uring": false,
		"disable_aio":      false,
	}
}

func (m *CloudHypervisorManager) vmConfig(req StartRequest) (any, error) {
	if len(req.Boot.DataLayerPaths) > MaxDataLayerDevices {
		return nil, errors.New("too many data disks")
	}
	mode := m.cfg.ConsoleMode
	if mode != ConsoleModeOff && mode != ConsoleModeNull && mode != ConsoleModeTty {
		return nil, errors.New("invalid console mode")
	}
	serials := make([]string, len(req.Boot.DataLayerPaths))
	disks := []any{rawDisk("/images/root.erofs", RootDiskSerial, true)}
	for i := range serials {
		serials[i] = fmt.Sprintf("sandbox-data-%d", i)
		disks = append(disks, rawDisk(dataDiskPath(i), serials[i], true))
	}
	disks = append(disks, rawDisk("/disks/upper.raw", WritableDiskSerial, false))
	cmdline, err := BuildKernelCmdline(serials)
	if err != nil {
		return nil, err
	}
	cpus := map[string]any{
		"boot_vcpus":      req.Shape.VCPUs,
		"max_vcpus":       req.Shape.VCPUs,
		"kvm_hyperv":      false,
		"max_phys_bits":   46,
		"nested":          false,
		"features":        map[string]any{},
		"core_scheduling": "Vm",
		"profile":         "Host",
	}
	config := map[string]any{
		"cpus": cpus,
		"memory": map[string]any{
			"size":           uint64(req.Shape.MemoryMiB) << 20,
			"shared":         false,
			"mergeable":      false,
			"hugepages":      false,
			"prefault":       false,
			"hotplug_method": "Acpi",
			"thp":            true,
		},
		"payload": map[string]any{
			"kernel":    "/boot/kernel",
			"initramfs": "/boot/initramfs",
			"cmdline":   cmdline,
		},
		"disks": disks,
		"vsock": map[string]any{
			"cid":         3,
			"socket":      "/run/vsock",
			"socket_type": "Stream",
			"id":          "sandbox-vsock",
			"pci_segment": 0,
		},
		"rng": map[string]any{
			"src":         "/dev/urandom",
			"pci_segment": 0,
		},
		"console": map[string]any{
			"mode":        mode,
			"pci_segment": 0,
		},
		"serial": map[string]any{
			"mode": ConsoleModeOff,
		},
		"pvpanic":         false,
		"watchdog":        false,
		"landlock_enable": false,
	}
	if goruntime.GOARCH == "amd64" {
		cpus["kvm_hint_realtime"] = false
		cpus["features"] = map[string]any{
			"amx": false,
		}
		config["debug_console"] = map[string]any{
			"mode":   ConsoleModeOff,
			"iobase": 0xe9,
		}
	}
	return config, nil
}

// Consume each expected key exactly once. Decoding into a map first would
// silently discard duplicate keys and could disagree with CH's deserializer.
func matchConfig(d *json.Decoder, want any) error {
	token, err := d.Token()
	if err != nil {
		return err
	}
	switch value := want.(type) {
	case map[string]any:
		if token != json.Delim('{') {
			return errors.New("expected config object")
		}
		for d.More() {
			key, err := d.Token()
			if err != nil {
				return err
			}
			name, ok := key.(string)
			child, exists := value[name]
			if !ok || !exists {
				return errors.New("unexpected or repeated config key")
			}
			delete(value, name)
			if err := matchConfig(d, child); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		if len(value) != 0 {
			return errors.New("missing config field")
		}
	case []any:
		if token != json.Delim('[') {
			return errors.New("expected disk list")
		}
		for i, child := range value {
			if err := matchConfig(d, child); err != nil {
				return fmt.Errorf("disk %d: %w", i, err)
			}
		}
		if d.More() {
			return errors.New("extra disk")
		}
	default:
		switch want.(type) {
		case int, uint32, uint64:
			want = json.Number(fmt.Sprint(want))
		}
		if token != want {
			return errors.New("unexpected config value")
		}
		return nil
	}
	_, err = d.Token()
	return err
}

func openSnapshotFile(dir, name string) (*os.File, unix.Stat_t, error) {
	var st unix.Stat_t
	f, err := openInstanceFile(unix.AT_FDCWD, filepath.Join(dir, name), unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOCTTY)
	if err != nil {
		return nil, st, err
	}
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		_ = f.Close()
		return nil, st, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size <= 0 {
		_ = f.Close()
		return nil, st, fmt.Errorf("invalid snapshot file %s", name)
	}
	return f, st, nil
}

func snapshotMemory(dir string) (unix.Stat_t, error) {
	f, st, err := openSnapshotFile(dir, "memory-ranges")
	if err != nil {
		return st, err
	}
	defer func() {
		_ = f.Close()
	}()
	if st.Size%int64(os.Getpagesize()) != 0 {
		return st, errors.New("unaligned snapshot memory")
	}
	return st, nil
}

func (m *CloudHypervisorManager) validateRestore(req RestoreRequest) error {
	memory, err := snapshotMemory(req.RestoreDir)
	if err != nil {
		return err
	}
	if memory.Size != int64(req.Shape.MemoryMiB)<<20 {
		return errors.New("snapshot memory size mismatch")
	}
	state, _, err := openSnapshotFile(req.RestoreDir, "state.json")
	if err != nil {
		return err
	}
	defer func() {
		_ = state.Close()
	}()
	config, st, err := openSnapshotFile(req.RestoreDir, "config.json")
	if err != nil {
		return err
	}
	defer func() {
		_ = config.Close()
	}()
	want, err := m.vmConfig(StartRequest{
		Shape: req.Shape,
		Boot:  req.Boot,
	})
	if err != nil {
		return err
	}
	const maxConfigSize = 1 << 20
	if st.Size > maxConfigSize {
		return errors.New("oversized snapshot config")
	}
	d := json.NewDecoder(io.LimitReader(config, maxConfigSize+1))
	d.UseNumber()
	if err := matchConfig(d, want); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("trailing snapshot config data")
	}
	return nil
}

type cowRange struct {
	offset uint64
	length uint64
}

func verifyCOW(r InstanceReceipt, restoreDir string) error {
	start, err := processStart(r.PID)
	if err != nil || start != r.StartTime {
		return errors.New("stale VMM receipt")
	}
	memory, err := snapshotMemory(restoreDir)
	if err != nil {
		return err
	}
	maps, err := os.Open(fmt.Sprintf("/proc/%d/maps", r.PID))
	if err != nil {
		return err
	}
	defer func() {
		_ = maps.Close()
	}()
	var ranges []cowRange
	s := bufio.NewScanner(maps)
	for s.Scan() {
		var low, high, offset, inode uint64
		var major, minor uint32
		var perms string
		_, err := fmt.Sscanf(s.Text(), "%x-%x %s %x %x:%x %d", &low, &high, &perms, &offset, &major, &minor, &inode)
		if err != nil {
			return fmt.Errorf("parse VMM maps: %w", err)
		}
		if inode != memory.Ino {
			continue
		}
		// Btrfs reports the superblock device in maps and the subvolume
		// device in stat. Resolve the mapped inode through procfs in that case.
		if unix.Mkdev(major, minor) != memory.Dev {
			var mapped unix.Stat_t
			link := fmt.Sprintf("/proc/%d/map_files/%x-%x", r.PID, low, high)
			if err := unix.Stat(link, &mapped); err != nil || mapped.Dev != memory.Dev || mapped.Ino != memory.Ino {
				continue
			}
		}
		if perms != "rw-p" || high <= low {
			return errors.New("unexpected snapshot memory mapping")
		}
		ranges = append(ranges, cowRange{
			offset: offset,
			length: high - low,
		})
	}
	if err := s.Err(); err != nil {
		return err
	}
	// Guest RAM windows need not be in file order in the host address space.
	slices.SortFunc(ranges, func(a, b cowRange) int {
		return cmp.Compare(a.offset, b.offset)
	})
	var covered uint64
	for _, region := range ranges {
		if region.offset != covered || region.length > uint64(memory.Size)-covered {
			return errors.New("invalid COW file coverage")
		}
		covered += region.length
	}
	if covered != uint64(memory.Size) {
		return errors.New("incomplete COW file coverage")
	}
	if end, err := processStart(r.PID); err != nil || end != start {
		return errors.New("VMM identity changed during COW verification")
	}
	return nil
}
