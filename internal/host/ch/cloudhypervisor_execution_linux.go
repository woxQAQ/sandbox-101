package ch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/erofs"
	"github.com/woxQAQ/silo/internal/host/guest"
	hostnet "github.com/woxQAQ/silo/internal/host/net"
	"github.com/woxQAQ/silo/internal/host/storage"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

func hostToolPath() string {
	parts := []string{}
	for _, p := range filepath.SplitList(os.Getenv("PATH")) {
		if filepath.IsAbs(p) {
			parts = append(parts, p)
		}
	}
	parts = append(parts, "/usr/sbin", "/usr/bin", "/sbin", "/bin")
	return strings.Join(parts, ":")
}

func runHostCommand(ctx context.Context, name string, args ...string) ([]byte, error) {
	c := exec.CommandContext(ctx, name, args...)
	c.Env = []string{"PATH=" + hostToolPath(), "LC_ALL=C"}
	b, e := c.CombinedOutput()
	if e != nil {
		return nil, fmt.Errorf("%s %v: %w: %.4096s", name, args, e, b)
	}
	return b, nil
}

func (b *CloudHypervisor) Prepare(ctx context.Context, r hosttypes.Resource) error {
	if err := b.ValidateHostConfig(ctx, r.Config); err != nil {
		return err
	}
	var image erofs.ImageManifest
	if err := fsutil.ReadJSON(filepath.Join(r.ImageDir, "image.json"), &image); err != nil {
		return fmt.Errorf("image not imported: %v", err)
	}
	if err := image.Verify(r.ImageDir, r.Config.Image); err != nil {
		return err
	}
	for _, dir := range []string{r.Dir, filepath.Dir(r.Disk), filepath.Join(r.Dir, "capture")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	if _, err := os.Stat(r.Disk); os.IsNotExist(err) {
		tmp := r.Disk + ".pending"
		_ = os.Remove(tmp)
		f, x := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if x != nil {
			return x
		}
		x = f.Truncate(r.Config.Shape.DiskMiB << 20)
		x = errors.Join(x, f.Close())
		if x != nil {
			return x
		}
		if _, x = runHostCommand(ctx, "mkfs.ext4", "-q", "-F", "-L", "sandbox-upper", tmp); x != nil {
			return x
		}
		if x = storage.SyncTree(filepath.Dir(r.Disk)); x != nil {
			return x
		}
		if x = os.Rename(tmp, r.Disk); x != nil {
			return x
		}
		if x = fsutil.SyncDir(filepath.Dir(r.Disk)); x != nil {
			return x
		}
	}
	return b.netManager().Prepare(ctx, r)
}

func (b *CloudHypervisor) Boot(ctx context.Context, r hosttypes.Resource, restore bool) error {
	obs, err := b.Inspect(ctx, r)
	if err != nil {
		return err
	}
	if obs.Booted {
		if restore {
			if err = b.verifyCOWMappings(r); err != nil {
				return err
			}
		}
		if obs.Paused {
			if err = b.arm(r); err != nil {
				return err
			}
			return b.Unpause(ctx, r)
		}
		return nil
	}
	tap, err := hostnet.OpenTapInNamespace(r)
	if err != nil {
		return err
	}
	defer func() {
		_ = tap.Close()
	}()
	client := b.client(r)
	if restore {
		if obs.Configured {
			return errors.New("partially loaded restore state requires inspection before retry")
		}
		return b.restoreVM(ctx, r, client, tap)
	}
	cfg, err := b.coldVMConfig(r)
	if err != nil {
		return err
	}
	if !obs.Configured {
		if err = client.vmCreate(ctx, cfg); err != nil {
			return err
		}
	}
	if err = b.ensureColdNetwork(ctx, client, tap); err != nil {
		return err
	}
	if err = b.arm(r); err != nil {
		return err
	}
	return client.vmBoot(ctx)
}

func (b *CloudHypervisor) restoreVM(
	ctx context.Context,
	r hosttypes.Resource,
	client chClient,
	tap *os.File,
) error {
	if err := b.validateCOW(r); err != nil {
		return err
	}
	if err := client.vmRestore(ctx, restoreConfig{
		SourceURL:         "file:///restore",
		Prefault:          false,
		MemoryRestoreMode: "CopyOnWrite",
		Resume:            false,
		NetFDs: []restoreNetFDs{
			{
				ID:     "net0",
				NumFDs: 1,
				FDs:    []int{int(tap.Fd())},
			},
		},
	}, int(tap.Fd())); err != nil {
		return err
	}
	if err := b.verifyCOWMappings(r); err != nil {
		return err
	}
	if err := b.arm(r); err != nil {
		return err
	}
	return b.Unpause(ctx, r)
}

func (b *CloudHypervisor) coldVMConfig(r hosttypes.Resource) (vmConfig, error) {
	image, bindings, err := erofs.RuntimeImage(r)
	if err != nil {
		return vmConfig{}, err
	}
	dataParameter, err := image.DataKernelParameter()
	if err != nil {
		return vmConfig{}, err
	}
	cmdline := fmt.Sprintf(
		"console=hvc0 panic=-1 reboot=k ip=192.168.127.2::192.168.127.1:255.255.255.252:sandbox:eth0:off sandbox.lower_serial=sandbox-root sandbox.upper_serial=sandbox-write sandbox.dns=%s",
		b.guestDNS(),
	)
	if dataParameter != "" {
		cmdline += " " + dataParameter
	}
	return vmConfig{
		CPUs: cpusConfig{
			BootVCPUs: r.Config.Shape.VCPUs,
			MaxVCPUs:  r.Config.Shape.VCPUs,
		},
		Memory: memoryConfig{
			Size:      r.Config.Shape.MemoryMiB << 20,
			Shared:    false,
			Hugepages: false,
			Mergeable: false,
		},
		Payload: payloadConfig{
			Kernel:    "/boot/kernel",
			Initramfs: "/boot/initramfs",
			Cmdline:   cmdline,
		},
		Disks: cloudDisks(bindings, b.opts.DiskRateLimiter),
		Vsock: vsockConfig{
			ID:     "vsock0",
			CID:    3,
			Socket: "/run/vsock",
		},
		Rng: rngConfig{
			Src: "/dev/urandom",
		},
		Console: consoleConfig{
			Mode: b.consoleMode(),
		},
		Serial: consoleConfig{
			Mode: "Null",
		},
	}, nil
}

// vm.create deliberately discards SCM_RIGHTS in the pinned CH API. Cold-add the
// TAP before boot through vm.add-net, which accepts descriptors. Omitting mtu
// avoids SIOCSIFMTU in the unprivileged VMM; the engine configured it beforehand.
func (b *CloudHypervisor) ensureColdNetwork(ctx context.Context, client chClient, tap *os.File) error {
	info, err := client.vmInfo(ctx)
	if err != nil {
		return err
	}
	if len(info.Config.Net) != 0 {
		// A daemon may have died after CH committed vm.add-net. Preserve the
		// already held queue rather than attaching a duplicate on replay.
		if len(info.Config.Net) != 1 || info.Config.Net[0].ID != "net0" || info.Config.Net[0].Tap != "" ||
			len(info.Config.Net[0].FDs) != 1 ||
			info.Config.Net[0].FDs[0] < 0 {
			return errors.New("configured cold network has no verified TAP descriptor")
		}
		return nil
	}
	return client.vmAddNet(ctx, netConfig{
		ID:          "net0",
		MAC:         "02:00:00:00:00:02",
		NumQueues:   2,
		QueueSize:   256,
		OffloadTSO:  false,
		OffloadUFO:  false,
		OffloadCSUM: false,
	}, int(tap.Fd()))
}

func (b *CloudHypervisor) validateCOW(r hosttypes.Resource) error {
	var cfg map[string]json.RawMessage
	if err := fsutil.ReadJSON(filepath.Join(r.RestoreDir, "config.json"), &cfg); err != nil {
		return err
	}
	for _, k := range []string{
		"devices",
		"user_devices",
		"vdpa",
		"balloon",
		"pvmemcontrol",
		"memory_zones",
		"platform",
		"landlock_rules",
	} {
		if v := cfg[k]; len(v) > 0 && string(v) != "null" && string(v) != "[]" && string(v) != "false" {
			return fmt.Errorf("unapproved COW device/configuration %s", k)
		}
	}
	var mem struct {
		Size        int64           `json:"size"`
		Shared      bool            `json:"shared"`
		Hugepages   bool            `json:"hugepages"`
		Mergeable   bool            `json:"mergeable"`
		HotplugSize int64           `json:"hotplug_size"`
		File        string          `json:"file"`
		Zones       json.RawMessage `json:"zones"`
	}
	if err := json.Unmarshal(cfg["memory"], &mem); err != nil {
		return err
	}
	if mem.Size != r.Config.Shape.MemoryMiB<<20 || mem.Shared || mem.Hugepages || mem.Mergeable ||
		mem.HotplugSize != 0 ||
		mem.File != "" ||
		(len(mem.Zones) > 0 && string(mem.Zones) != "null" && string(mem.Zones) != "[]") {
		return errors.New("COW requires static private RAM without zones")
	}
	// Only snapshots of this exact engine layout are accepted. Configuration
	// checks supplement the published manifest's checksums and compatibility ID.
	var disks []diskConfig
	if err := json.Unmarshal(cfg["disks"], &disks); err != nil {
		return err
	}
	_, bindings, err := erofs.RuntimeImage(r)
	if err != nil {
		return err
	}
	if err = validateSnapshotDisks(disks, cloudDisks(bindings, b.opts.DiskRateLimiter)); err != nil {
		return err
	}
	st, err := os.Stat(filepath.Join(r.RestoreDir, "memory-ranges"))
	if err != nil {
		return err
	}
	if st.Size() < mem.Size || st.Size()%int64(os.Getpagesize()) != 0 {
		return errors.New("unaligned or truncated COW memory file")
	}
	return storage.ValidateCOWTopology(r.RestoreDir, uint64(mem.Size))
}

func (b *CloudHypervisor) Pause(ctx context.Context, r hosttypes.Resource) error {
	return b.client(r).vmPause(ctx)
}

func (b *CloudHypervisor) Unpause(ctx context.Context, r hosttypes.Resource) error {
	return b.client(r).vmResume(ctx)
}

// PrepareCaptureWriter delegates only the pinned CH leaf, before source pause.
func (b *CloudHypervisor) PrepareCaptureWriter(r hosttypes.Resource, dst string) error {
	return storage.DelegateCapture(r, dst, int(b.opts.UID), int(b.opts.GID))
}

func (b *CloudHypervisor) Capture(ctx context.Context, r hosttypes.Resource, dst string) error {
	rel, err := filepath.Rel(filepath.Join(r.Dir, "capture"), dst)
	parts := strings.Split(rel, string(filepath.Separator))
	if err != nil || len(parts) != 2 || !storage.ValidResourceID(parts[0], "op-") || parts[1] != "ch" {
		return errors.New("capture outside prepared CH leaf")
	}
	leaf, err := storage.OpenCaptureDir(dst)
	if err != nil {
		return err
	}
	st, err := leaf.Stat()
	_ = leaf.Close()
	if err != nil {
		return err
	}
	owner := st.Sys().(*syscall.Stat_t)
	if owner.Uid != b.opts.UID || owner.Gid != b.opts.GID || st.Mode().Perm() != 0o700 {
		return errors.New("capture writer leaf was not prepared")
	}
	return b.client(r).vmSnapshot(ctx, snapshotConfig{
		DestinationURL: "file:///capture/" + filepath.ToSlash(rel),
	})
}

func (b *CloudHypervisor) Agent(ctx context.Context, r hosttypes.Resource, restore bool) error {
	return guest.SystemAgent(ctx, filepath.Join(r.RunDir, "io", "vsock"), r.Instance, restore)
}
