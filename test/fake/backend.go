// Package fake provides deterministic in-process doubles for Silo's external
// physical boundaries (hypervisor VMMs, guest vsock agents, and host egress).
package fake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
)

// Backend simulates host-side VMM lifecycle, static-RAM COW snapshot capture,
// and direct network policy enforcement against private disk/socket files.
// All control-plane state, budgets, and reconciliation run on real SQLite.
type Backend struct {
	Mu              sync.Mutex
	Resources       map[string]host.Resource
	Observations    map[string]host.Observation
	Counts          map[string]int
	FailBoot        bool
	InspectError    error
	OnEffect        func(op string)
	Before          func(op string, resource host.Resource) error
	BeforeCtx       func(ctx context.Context, op string, resource host.Resource) error
	OnLaunch        func(resource host.Resource, restore bool)
	OnAgent         func(ctx context.Context, resource host.Resource, restore bool) error
	PolicyMu        sync.Mutex
	InstalledPolicy map[string]*host.NetworkPolicy
	VerifyPolicyErr error
}

// NewBackend creates a fresh in-memory VMM backend double.
func NewBackend() *Backend {
	return &Backend{
		Resources:       map[string]host.Resource{},
		Observations:    map[string]host.Observation{},
		Counts:          map[string]int{},
		InstalledPolicy: map[string]*host.NetworkPolicy{},
	}
}

func (b *Backend) Compatibility() string {
	return "fake-vmm-backend"
}

func (b *Backend) ValidateHostConfig(context.Context, host.Config) error {
	return nil
}

// Effect runs b.OnEffect and b.Before (if configured) and increments the call counter for name.
func (b *Backend) Effect(name string, resource host.Resource) error {
	return b.effectCtx(context.Background(), name, resource)
}

func (b *Backend) effectCtx(ctx context.Context, name string, resource host.Resource) error {
	if b.OnEffect != nil {
		b.OnEffect("backend." + name)
	}
	if b.Before != nil {
		if err := b.Before(name, resource); err != nil {
			return err
		}
	}
	if b.BeforeCtx != nil {
		if err := b.BeforeCtx(ctx, name, resource); err != nil {
			return err
		}
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	b.Counts[name]++
	return nil
}

// Count returns how many times the named VMM effect was invoked.
func (b *Backend) Count(name string) int {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	return b.Counts[name]
}

func (b *Backend) Prepare(ctx context.Context, resource host.Resource) error {
	if err := b.effectCtx(ctx, "prepare", resource); err != nil {
		return err
	}
	for _, directory := range []string{filepath.Dir(resource.Disk), filepath.Join(resource.Dir, "capture")} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			return err
		}
	}
	file, err := os.OpenFile(resource.Disk, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if os.IsExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	err = file.Truncate(resource.Config.Shape.DiskMiB << 20)
	return errors.Join(err, file.Close(), ctx.Err())
}

func (b *Backend) Inspect(ctx context.Context, resource host.Resource) (host.Observation, error) {
	if b.Before != nil {
		if err := b.Before("inspect", resource); err != nil {
			return host.Observation{}, err
		}
	}
	if b.BeforeCtx != nil {
		if err := b.BeforeCtx(ctx, "inspect", resource); err != nil {
			return host.Observation{}, err
		}
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if b.InspectError != nil {
		return host.Observation{}, b.InspectError
	}
	if known, exists := b.Resources[resource.VMID]; exists && !reflect.DeepEqual(known, resource) {
		return host.Observation{}, fmt.Errorf("unknown instance or sibling")
	}
	return b.Observations[resource.VMID], nil
}

func (b *Backend) Launch(ctx context.Context, resource host.Resource, restore bool) error {
	if err := b.effectCtx(ctx, "launch", resource); err != nil {
		return err
	}
	b.Mu.Lock()
	if b.Observations[resource.VMID].Alive {
		b.Mu.Unlock()
		return fmt.Errorf("duplicate live launch")
	}
	for _, directory := range []string{filepath.Join(resource.RunDir, "io"), filepath.Join(resource.RunDir, "root")} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			b.Mu.Unlock()
			return err
		}
	}
	for _, name := range []string{"launch.json", "process.json", "console.log"} {
		if err := os.WriteFile(filepath.Join(resource.RunDir, name), []byte("fake vmm run"), 0o600); err != nil {
			b.Mu.Unlock()
			return err
		}
	}
	directory, err := unix.Open(filepath.Join(resource.RunDir, "io"), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		b.Mu.Unlock()
		return err
	}
	defer func() {
		_ = unix.Close(directory)
	}()
	for _, sockName := range []string{"api.sock", "vsock"} {
		socket, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			b.Mu.Unlock()
			return err
		}
		bindErr := unix.Bind(socket, &unix.SockaddrUnix{
			Name: fmt.Sprintf("/proc/self/fd/%d/%s", directory, sockName),
		})
		_ = unix.Close(socket)
		if bindErr != nil {
			b.Mu.Unlock()
			return bindErr
		}
	}
	b.Resources[resource.VMID] = resource
	b.Observations[resource.VMID] = host.Observation{
		Alive:     true,
		PID:       1000 + b.Counts["launch"],
		StartTime: uint64(b.Counts["launch"]),
	}
	onLaunch := b.OnLaunch
	b.Mu.Unlock()
	if onLaunch != nil {
		onLaunch(resource, restore)
	}
	return nil
}

func (b *Backend) Boot(ctx context.Context, resource host.Resource, _ bool) error {
	if err := b.effectCtx(ctx, "boot", resource); err != nil {
		return err
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if b.FailBoot {
		return fmt.Errorf("fake boot failure")
	}
	observation := b.Observations[resource.VMID]
	observation.Booted, observation.Configured = true, true
	b.Observations[resource.VMID] = observation
	return nil
}

func (b *Backend) Agent(ctx context.Context, resource host.Resource, restore bool) error {
	if err := b.effectCtx(ctx, "agent", resource); err != nil {
		return err
	}
	if b.OnAgent != nil {
		return b.OnAgent(ctx, resource, restore)
	}
	return nil
}

func (b *Backend) Stop(ctx context.Context, resource host.Resource) error {
	if err := b.effectCtx(ctx, "stop", resource); err != nil {
		return err
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if known, exists := b.Resources[resource.VMID]; exists && !reflect.DeepEqual(known, resource) {
		return fmt.Errorf("refusing another instance")
	}
	b.Observations[resource.VMID] = host.Observation{}
	return nil
}

func (b *Backend) SetNetworkEnabled(ctx context.Context, resource host.Resource, enabled bool) error {
	if err := b.effectCtx(ctx, "network", resource); err != nil {
		return err
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	observation := b.Observations[resource.VMID]
	observation.Network = enabled
	b.Observations[resource.VMID] = observation
	return nil
}

func (b *Backend) Remove(ctx context.Context, resource host.Resource) error {
	if err := b.effectCtx(ctx, "remove", resource); err != nil {
		return err
	}
	b.Mu.Lock()
	if b.Observations[resource.VMID].Alive {
		b.Mu.Unlock()
		return fmt.Errorf("refusing live removal")
	}
	b.Mu.Unlock()

	// Removing a VM destroys its network namespace and any installed direct policy.
	b.PolicyMu.Lock()
	delete(b.InstalledPolicy, resource.VMID)
	b.PolicyMu.Unlock()
	return nil
}

func (b *Backend) Pause(ctx context.Context, resource host.Resource) error {
	if err := b.effectCtx(ctx, "pause", resource); err != nil {
		return err
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	observation := b.Observations[resource.VMID]
	if !observation.Alive {
		return fmt.Errorf("fake source is not alive")
	}
	observation.Paused = true
	b.Observations[resource.VMID] = observation
	return nil
}

func (b *Backend) Unpause(ctx context.Context, resource host.Resource) error {
	if err := b.effectCtx(ctx, "resume", resource); err != nil {
		return err
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	observation := b.Observations[resource.VMID]
	if !observation.Alive {
		return fmt.Errorf("fake source is not alive")
	}
	observation.Paused = false
	b.Observations[resource.VMID] = observation
	return nil
}

func (b *Backend) Capture(ctx context.Context, resource host.Resource, directory string) error {
	if err := b.effectCtx(ctx, "capture", resource); err != nil {
		return err
	}
	observation, err := b.Inspect(context.Background(), resource)
	if err != nil {
		return err
	}
	if !observation.Alive || !observation.Paused {
		return fmt.Errorf("fake capture requires paused source")
	}
	size := resource.Config.Shape.MemoryMiB << 20
	managerBytes, err := json.Marshal(map[string]any{
		"boot_ram":    size,
		"current_ram": size,
		"guest_ram_mappings": []any{
			map[string]any{
				"gpa":         0,
				"size":        size,
				"zone_id":     "mem0",
				"virtio_mem":  false,
				"file_offset": 0,
			},
		},
		"memory_ranges": map[string]any{
			"data": []any{
				map[string]any{
					"gpa":    0,
					"length": size,
				},
			},
		},
	})
	if err != nil {
		return err
	}
	stateBytes, err := json.Marshal(map[string]any{
		"snapshots": map[string]any{
			"memory-manager": map[string]any{
				"snapshot_data": map[string]any{
					"state": string(managerBytes),
				},
			},
		},
	})
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(directory, "config.json"), []byte("{}"), 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(directory, "state.json"), stateBytes, 0o600); err != nil {
		return err
	}
	memPath := filepath.Join(directory, "memory-ranges")
	file, err := os.OpenFile(memPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(file.Truncate(size), file.Close())
}

func (b *Backend) InstallNetworkPolicy(ctx context.Context, r host.Resource, p *host.NetworkPolicy) error {
	op := "install_policy"
	if p == nil {
		op = "revoke_policy"
	}
	if err := b.effectCtx(ctx, op, r); err != nil {
		return err
	}
	b.Mu.Lock()
	netActive := b.Observations[r.VMID].Network
	b.Mu.Unlock()
	if netActive {
		return errors.New("all owned interfaces must be down before policy replacement")
	}
	if err := host.ValidateNetworkPolicy(p); err != nil {
		return err
	}
	b.PolicyMu.Lock()
	defer b.PolicyMu.Unlock()
	if b.InstalledPolicy == nil {
		b.InstalledPolicy = map[string]*host.NetworkPolicy{}
	}
	if p == nil {
		delete(b.InstalledPolicy, r.VMID)
		return nil
	}
	copied := *p
	copied.AllowedCIDRs = append([]string(nil), p.AllowedCIDRs...)
	b.InstalledPolicy[r.VMID] = &copied
	return nil
}

func (b *Backend) VerifyNetworkPolicy(_ context.Context, r host.Resource, p *host.NetworkPolicy) error {
	if b.OnEffect != nil {
		b.OnEffect("backend.verify_policy")
	}
	b.PolicyMu.Lock()
	defer b.PolicyMu.Unlock()
	if b.VerifyPolicyErr != nil {
		return b.VerifyPolicyErr
	}
	installed, ok := b.InstalledPolicy[r.VMID]
	if !ok {
		return errors.New("direct policy not installed")
	}
	if !reflect.DeepEqual(installed, p) {
		return errors.New("installed direct policy differs from expected")
	}
	return nil
}

func (b *Backend) InspectQuarantine(_ context.Context, resource host.Resource) host.QuarantineObservation {
	if b.OnEffect != nil {
		b.OnEffect("backend.inspect_quarantine")
	}
	var inspectErr error
	if b.Before != nil {
		inspectErr = b.Before("inspect", resource)
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if inspectErr == nil && b.InspectError != nil {
		inspectErr = b.InspectError
	}
	obs := b.Observations[resource.VMID]
	out := host.QuarantineObservation{
		ProcessAlive:   obs.Alive,
		NetworkPresent: obs.Network,
	}
	if obs.Alive && obs.PID > 0 {
		out.LivePIDs = []int{obs.PID}
	}
	if resource.VMID != "" && resource.Instance != "" {
		out.CgroupScopes = []string{resource.VMID + "-" + resource.Instance}
	}
	if inspectErr != nil {
		out.InspectError = inspectErr.Error()
	}
	return out
}

func (b *Backend) PurgeQuarantine(ctx context.Context, resource host.Resource, force bool) error {
	if err := b.effectCtx(ctx, "purge_quarantine", resource); err != nil {
		return err
	}
	b.Mu.Lock()
	obs := b.Observations[resource.VMID]
	if obs.Alive && !force {
		b.Mu.Unlock()
		return errs.Fail(host.ErrConflict, "fake.purge_quarantine.live_process")
	}
	delete(b.Observations, resource.VMID)
	delete(b.Resources, resource.VMID)
	b.Mu.Unlock()

	b.PolicyMu.Lock()
	delete(b.InstalledPolicy, resource.VMID)
	b.PolicyMu.Unlock()
	return nil
}
