package ch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

type processReceipt struct {
	Instance  string `json:"instance"`
	PID       int    `json:"pid"`
	StartTime uint64 `json:"start_time"`
	BootID    string `json:"boot_id"`
}

func procStart(pid int) (uint64, byte, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, 0, err
	}
	end := strings.LastIndexByte(string(data), ')')
	if end < 0 {
		return 0, 0, fmt.Errorf("invalid proc stat")
	}
	f := strings.Fields(string(data[end+1:]))
	if len(f) < 20 {
		return 0, 0, fmt.Errorf("short proc stat")
	}
	start, err := strconv.ParseUint(f[19], 10, 64)
	return start, f[0][0], err
}

var bootIDPath = "/proc/sys/kernel/random/boot_id"

func bootID() (string, error) {
	b, err := os.ReadFile(bootIDPath)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(b))
	if id == "" {
		return "", errors.New("empty kernel boot_id")
	}
	return id, nil
}

func (b *CloudHypervisor) scope(r hosttypes.Resource) string {
	return filepath.Join(b.opts.CgroupRoot, r.VMID+"-"+r.Instance)
}

func (b *CloudHypervisor) readProcessReceipt(r hosttypes.Resource) (processReceipt, bool, error) {
	var p processReceipt
	if r.Instance == "" {
		return p, false, nil
	}
	err := fsutil.ReadJSON(filepath.Join(r.RunDir, "process.json"), &p)
	if errors.Is(err, os.ErrNotExist) {
		pids, x := readScopePIDs(b.scope(r))
		if x != nil {
			return p, false, errs.Uncertain(x, "ch.process.read_cgroup_procs",
				slog.String("vm", r.VMID),
				slog.String("instance", r.Instance),
			)
		}
		if len(pids) > 0 {
			return p, false, errs.NewUncertain("ch.process.missing_receipt",
				slog.String("vm", r.VMID),
				slog.String("instance", r.Instance),
			)
		}
		return p, false, nil
	}
	if err != nil {
		return p, false, errs.Wrap(err, "ch.process.read_receipt",
			slog.String("vm", r.VMID),
			slog.String("instance", r.Instance),
		)
	}
	if p.Instance != r.Instance {
		return p, false, errs.New("ch.process.instance_mismatch",
			slog.String("vm", r.VMID),
			slog.String("want_instance", r.Instance),
			slog.String("got_instance", p.Instance),
		)
	}
	currentBootID, err := bootID()
	if err != nil {
		return p, false, errs.Uncertain(err, "ch.process.read_boot_id",
			slog.String("vm", r.VMID),
			slog.String("instance", r.Instance),
		)
	}
	if p.BootID != currentBootID {
		return p, false, nil
	}
	return p, true, nil
}

func (b *CloudHypervisor) verifyProcessIdentity(r hosttypes.Resource, p processReceipt) error {
	src, err := os.Stat(b.opts.Binary)
	if err != nil {
		return errs.Uncertain(err, "ch.process.stat_binary",
			slog.String("vm", r.VMID),
		)
	}
	exeLink := fmt.Sprintf("/proc/%d/exe", p.PID)
	actual, err := os.Stat(exeLink)
	if err != nil {
		return errs.Uncertain(err, "ch.process.stat_exe",
			slog.String("vm", r.VMID),
			slog.Int("pid", p.PID),
		)
	}
	if !os.SameFile(src, actual) {
		// Allow surviving VMM processes whose binary was upgraded in place.
		target, readErr := os.Readlink(exeLink)
		expected, absErr := filepath.EvalSymlinks(b.opts.Binary)
		if readErr != nil || absErr != nil || (target != expected && target != expected+" (deleted)") {
			return errs.New("ch.process.exe_mismatch",
				slog.String("vm", r.VMID),
				slog.Int("pid", p.PID),
			)
		}
	}
	cgroup, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", p.PID))
	if err != nil {
		return errs.Uncertain(err, "ch.process.read_proc_cgroup",
			slog.String("vm", r.VMID),
			slog.Int("pid", p.PID),
		)
	}
	if !strings.Contains(string(cgroup), "/"+filepath.Base(b.scope(r))+"\n") {
		return errs.New("ch.process.cgroup_mismatch",
			slog.String("vm", r.VMID),
			slog.Int("pid", p.PID),
		)
	}
	return nil
}

func (b *CloudHypervisor) process(r hosttypes.Resource) (processReceipt, bool, error) {
	p, ok, err := b.readProcessReceipt(r)
	if !ok || err != nil {
		return p, false, err
	}
	start, state, err := procStart(p.PID)
	if os.IsNotExist(err) {
		return p, false, nil
	}
	if err != nil {
		return p, false, errs.Uncertain(err, "ch.process.read_proc_stat",
			slog.String("vm", r.VMID),
			slog.Int("pid", p.PID),
		)
	}
	if start != p.StartTime {
		pids, x := readScopePIDs(b.scope(r))
		if x != nil {
			return p, false, errs.Uncertain(x, "ch.process.pid_reused_read_cgroup",
				slog.String("vm", r.VMID),
				slog.Int("pid", p.PID),
			)
		}
		if len(pids) == 0 {
			return p, false, nil
		}
		return p, false, errs.NewUncertain("ch.process.pid_reused_live_scope",
			slog.String("vm", r.VMID),
			slog.Int("pid", p.PID),
		)
	}
	if state == 'Z' || state == 'X' {
		return p, false, nil
	}
	if err := b.verifyProcessIdentity(r, p); err != nil {
		return p, false, err
	}
	return p, true, nil
}

func (b *CloudHypervisor) Inspect(ctx context.Context, r hosttypes.Resource) (hosttypes.Observation, error) {
	entries, x := os.ReadDir(b.opts.CgroupRoot)
	if x != nil && !os.IsNotExist(x) {
		return hosttypes.Observation{}, errs.Uncertain(x, "ch.inspect.read_cgroup_root",
			slog.String("vm", r.VMID),
		)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), r.VMID+"-") && entry.Name() != filepath.Base(b.scope(r)) {
			procs, x := os.ReadFile(filepath.Join(b.opts.CgroupRoot, entry.Name(), "cgroup.procs"))
			if x != nil {
				return hosttypes.Observation{}, errs.Uncertain(x, "ch.inspect.read_sibling_cgroup",
					slog.String("vm", r.VMID),
					slog.String("scope", entry.Name()),
				)
			}
			if strings.TrimSpace(string(procs)) != "" {
				return hosttypes.Observation{}, errs.NewUncertain("ch.inspect.unrecorded_live_scope",
					slog.String("vm", r.VMID),
					slog.String("scope", entry.Name()),
				)
			}
		}
	}
	netUp, err := b.netManager().Inspect(ctx, r)
	if err != nil {
		return hosttypes.Observation{}, errs.Uncertain(err, "ch.inspect.network",
			slog.String("vm", r.VMID),
			slog.String("instance", r.Instance),
		)
	}
	p, alive, err := b.process(r)
	if err != nil {
		return hosttypes.Observation{}, err
	}
	obs := hosttypes.Observation{
		Alive:   alive,
		Network: netUp,
	}
	if !alive {
		return obs, nil
	}
	obs.PID = p.PID
	obs.StartTime = p.StartTime
	info, err := b.client(r).vmInfo(ctx)
	if err != nil {
		if errors.Is(err, errCHNotFound) {
			return obs, nil
		}
		return obs, errs.Uncertain(err, "ch.inspect.vm_info",
			slog.String("vm", r.VMID),
			slog.String("instance", r.Instance),
			slog.Int("pid", p.PID),
		)
	}
	obs.Configured = true
	obs.Paused = info.State == "Paused"
	obs.Booted = info.State == "Paused" || info.State == "Running"
	return obs, nil
}

func (b *CloudHypervisor) setupScope(r hosttypes.Resource, loading bool) error {
	path := b.scope(r)
	if err := os.Mkdir(path, 0o700); err != nil && !os.IsExist(err) {
		return err
	}
	limits := b.opts.CgroupLimits.normalized()
	cpu := fmt.Sprintf("%d 100000", r.Config.Shape.VCPUs*100000)
	if loading {
		cpu = "max 100000"
	}
	values := map[string]string{
		"memory.max":      strconv.FormatInt((r.Config.Shape.MemoryMiB+limits.MemoryOverheadMiB)<<20, 10),
		"memory.swap.max": "0",
		"pids.max":        strconv.Itoa(limits.PidsMax),
		"cpu.max":         cpu,
		"cpu.max.burst":   strconv.Itoa(limits.CPUBurstUs),
		"cpu.weight":      strconv.Itoa(limits.CPUWeight),
		"io.max":          b.opts.IOMax,
	}
	for name, value := range values {
		if err := os.WriteFile(filepath.Join(path, name), []byte(value), 0o600); err != nil {
			return fmt.Errorf("cgroup %s: %v", name, err)
		}
	}
	return nil
}

func (b *CloudHypervisor) arm(r hosttypes.Resource) error {
	return os.WriteFile(
		filepath.Join(b.scope(r), "cpu.max"),
		fmt.Appendf(nil, "%d 100000", r.Config.Shape.VCPUs*100000),
		0o600,
	)
}

func (b *CloudHypervisor) prepareLaunchSpec(ctx context.Context, r hosttypes.Resource, restore bool) (string, error) {
	if _, err := os.Lstat(filepath.Join(r.RunDir, "process.json")); err == nil {
		return "", errors.New("this instance previously launched and exited; submit a new intent after inspection")
	} else if !os.IsNotExist(err) {
		return "", err
	}
	if err := b.ValidateHostConfig(ctx, r.Config); err != nil {
		return "", err
	}
	if err := b.setupScope(r, restore); err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Join(r.RunDir, "io"), 0o700); err != nil {
		return "", err
	}
	if err := os.Chown(filepath.Join(r.RunDir, "io"), int(b.opts.UID), int(b.opts.GID)); err != nil {
		return "", err
	}
	if err := os.Chown(r.Disk, int(b.opts.UID), int(b.opts.GID)); err != nil {
		return "", err
	}
	root := filepath.Join(r.RunDir, "root")
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", err
	}
	spec := launchSpec{
		Resource: r,
		Binary:   b.opts.Binary,
		Root:     root,
		UID:      b.opts.UID,
		GID:      b.opts.GID,
	}
	specPath := filepath.Join(r.RunDir, "launch.json")
	if err := fsutil.WriteJSON(specPath, spec); err != nil {
		return "", err
	}
	return specPath, nil
}

func (b *CloudHypervisor) waitLauncherReady(ctx context.Context, r hosttypes.Resource, exited <-chan error) error {
	client := b.client(r)
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case waitErr := <-exited:
			return fmt.Errorf("launcher exited before publishing API (preserve scope and console.log): %v", waitErr)
		case <-deadline.C:
			return errors.New("launcher did not publish a usable API; preserve scope and console.log")
		case <-tick.C:
			if _, alive, x := b.process(r); x == nil && alive {
				if x = client.ping(ctx); x == nil {
					return nil
				}
			}
		}
	}
}

func (b *CloudHypervisor) Launch(ctx context.Context, r hosttypes.Resource, restore bool) error {
	specPath, err := b.prepareLaunchSpec(ctx, r, restore)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	scope, err := os.Open(b.scope(r))
	if err != nil {
		return err
	}
	defer func() {
		_ = scope.Close()
	}()
	log, err := os.OpenFile(filepath.Join(r.RunDir, "console.log"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		_ = log.Close()
	}()
	cmd := exec.Command(exe, "--internal-launch", specPath)
	cmd.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "GOMAXPROCS=1"}
	cmd.Stdout = log
	cmd.Stderr = log
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid:      true,
		Cloneflags:  unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWIPC | unix.CLONE_NEWUTS,
		UseCgroupFD: true,
		CgroupFD:    int(scope.Fd()),
		Pdeathsig:   0,
	}
	if err = cmd.Start(); err != nil {
		return fmt.Errorf("isolated CLONE_INTO_CGROUP launcher failed: %v", err)
	}
	// Wait reaps the child and reports premature launcher exits immediately
	// without supervising or forwarding signals to a healthy VMM.
	exited := make(chan error, 1)
	go func() {
		exited <- cmd.Wait()
	}()
	return b.waitLauncherReady(ctx, r, exited)
}

func pollPidfdExit(ctx context.Context, fd int, timeout time.Duration) (bool, error) {
	poll := []unix.PollFd{
		{
			Fd:     int32(fd),
			Events: unix.POLLIN,
		},
	}
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	for {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		waitMs := 1000
		if !deadline.IsZero() {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return false, nil
			}
			if ms := int(remaining.Milliseconds()); ms < waitMs {
				if ms < 1 {
					ms = 1
				}
				waitMs = ms
			}
		}
		n, err := unix.Poll(poll, waitMs)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return false, err
		}
		if n > 0 {
			return true, nil
		}
	}
}

func (b *CloudHypervisor) Stop(ctx context.Context, r hosttypes.Resource) error {
	p, alive, err := b.process(r)
	if err != nil {
		return err
	}
	if !alive {
		return nil
	}
	fd, err := unix.PidfdOpen(p.PID, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = unix.Close(fd)
	}()
	start, _, err := procStart(p.PID)
	if err != nil {
		return err
	}
	if start != p.StartTime {
		return errors.New("process changed before signal")
	}
	// Attempt a bounded graceful VMM shutdown first so Cloud Hypervisor flushes
	// and closes virtio backends cleanly; fall back to pidfd SIGKILL on any error
	// or timeout so termination remains deterministic and free of PID-reuse races.
	if b.opts.GracefulShutdownTimeout > 0 {
		shutCtx, cancel := context.WithTimeout(ctx, b.opts.GracefulShutdownTimeout)
		shutErr := chClient{
			SocketPath: filepath.Join(r.RunDir, "io", "api.sock"),
			Timeout:    b.opts.GracefulShutdownTimeout,
		}.vmShutdown(shutCtx)
		cancel()
		if shutErr == nil {
			if exited, pollErr := pollPidfdExit(ctx, fd, b.opts.GracefulShutdownTimeout); pollErr != nil {
				return pollErr
			} else if exited {
				return nil
			}
		}
	}
	// SIGKILL via pidfd has no PID-reuse race and also works for namespace PID 1.
	if err = unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0); err != nil && !errors.Is(err, unix.ESRCH) {
		return err
	}
	_, err = pollPidfdExit(ctx, fd, 0)
	return err
}

func (b *CloudHypervisor) Remove(ctx context.Context, r hosttypes.Resource) error {
	_, alive, err := b.process(r)
	if err != nil {
		return err
	}
	if alive {
		return errors.New("refusing cleanup of live VMM")
	}
	if err = b.netManager().Remove(ctx, r); err != nil {
		return err
	}
	// All historical instance scopes must be empty before release of ownership.
	return b.removeEmptyScopes(r.VMID, "ch.remove.historical_scope_populated")
}
