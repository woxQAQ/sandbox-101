package ch

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

const quarantineKillTimeout = 5 * time.Second

// InspectQuarantine observes owned cgroup scopes, process receipt status, and
// network presence for one quarantined VM without failing on broken receipts.
func (b *CloudHypervisor) InspectQuarantine(ctx context.Context, r hosttypes.Resource) hosttypes.QuarantineObservation {
	var obs hosttypes.QuarantineObservation
	var inspectErrs []string

	scopes, scopeErr := b.matchingScopes(r.VMID)
	if scopeErr != nil {
		inspectErrs = append(inspectErrs, scopeErr.Error())
	} else {
		for _, scopePath := range scopes {
			obs.CgroupScopes = append(obs.CgroupScopes, filepath.Base(scopePath))
			pids, err := readScopePIDs(scopePath)
			if err != nil {
				inspectErrs = append(inspectErrs, err.Error())
				continue
			}
			obs.LivePIDs = append(obs.LivePIDs, pids...)
		}
	}

	if vmObs, err := b.Inspect(ctx, r); err != nil {
		inspectErrs = append(inspectErrs, err.Error())
	} else if vmObs.Alive {
		obs.ProcessAlive = true
		if vmObs.PID > 0 {
			obs.LivePIDs = append(obs.LivePIDs, vmObs.PID)
		}
	}

	if len(obs.LivePIDs) > 0 {
		obs.ProcessAlive = true
		slices.Sort(obs.LivePIDs)
		obs.LivePIDs = slices.Compact(obs.LivePIDs)
	}
	if len(inspectErrs) > 0 {
		obs.InspectError = strings.Join(inspectErrs, "; ")
	}

	netUp, netErr := b.netManager().Inspect(ctx, r)
	obs.NetworkPresent = netUp
	if netErr != nil {
		obs.NetworkError = netErr.Error()
	}
	return obs
}

// PurgeQuarantine tears down host resources for one quarantined VM. When force
// is false, it refuses removal if any owned cgroup scope still holds live PIDs
// or if the verified process receipt still reports a live VMM. When force is
// true, it kills remaining processes in owned scopes and waits for them to exit
// before removing network state and empty cgroup directories.
func (b *CloudHypervisor) PurgeQuarantine(ctx context.Context, r hosttypes.Resource, force bool) error {
	if r.VMID == "" {
		return errs.InvalidInput("ch.purge_quarantine", "vm_id is required")
	}
	scopes, err := b.matchingScopes(r.VMID)
	if err != nil {
		return err
	}
	livePIDs, err := collectScopesPIDs(scopes)
	if err != nil {
		return err
	}

	// If the process receipt happens to be valid and alive, respect it too.
	_, procAlive, procErr := b.process(r)
	if procErr == nil && procAlive {
		if !force {
			return errs.Fail(hosttypes.ErrConflict, "ch.purge_quarantine.live_process",
				slog.String("vm", r.VMID),
			)
		}
		if err := b.Stop(ctx, r); err != nil {
			return err
		}
	}

	if len(livePIDs) > 0 {
		if !force {
			return errs.Fail(hosttypes.ErrConflict, "ch.purge_quarantine.live_processes",
				slog.String("vm", r.VMID),
				slog.Int("live_pids", len(livePIDs)),
			)
		}
		if err := b.killScopesAndWait(ctx, r.VMID, scopes); err != nil {
			return err
		}
	}

	// Network teardown still enforces strict ownership checks inside net.Manager.
	if err := b.netManager().Remove(ctx, r); err != nil {
		return err
	}

	return b.removeEmptyScopes(r.VMID)
}

func (b *CloudHypervisor) matchingScopes(vmID string) ([]string, error) {
	if vmID == "" || b.opts.CgroupRoot == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(b.opts.CgroupRoot)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, errs.Uncertain(err, "ch.quarantine.read_cgroup_root",
			slog.String("vm", vmID),
		)
	}
	prefix := vmID + "-"
	var scopes []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) {
			scopes = append(scopes, filepath.Join(b.opts.CgroupRoot, entry.Name()))
		}
	}
	slices.Sort(scopes)
	return scopes, nil
}

func readScopePIDs(scopePath string) ([]int, error) {
	data, err := os.ReadFile(filepath.Join(scopePath, "cgroup.procs"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, errs.Uncertain(err, "ch.quarantine.read_cgroup_procs",
			slog.String("scope", filepath.Base(scopePath)),
		)
	}
	fields := strings.Fields(string(data))
	if len(fields) == 0 {
		return nil, nil
	}
	pids := make([]int, 0, len(fields))
	for _, field := range fields {
		pid, parseErr := strconv.Atoi(field)
		if parseErr != nil || pid <= 0 {
			return nil, errs.NewUncertain("ch.quarantine.invalid_cgroup_pid",
				slog.String("scope", filepath.Base(scopePath)),
				slog.String("token", field),
			)
		}
		pids = append(pids, pid)
	}
	return pids, nil
}

func collectScopesPIDs(scopes []string) ([]int, error) {
	var all []int
	for _, scopePath := range scopes {
		pids, err := readScopePIDs(scopePath)
		if err != nil {
			return nil, err
		}
		all = append(all, pids...)
	}
	slices.Sort(all)
	return slices.Compact(all), nil
}

func (b *CloudHypervisor) killScopesAndWait(ctx context.Context, vmID string, scopes []string) error {
	for _, scopePath := range scopes {
		if err := killScope(scopePath); err != nil {
			return err
		}
	}
	waitCtx, cancel := context.WithTimeout(ctx, quarantineKillTimeout)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		remaining, err := collectScopesPIDs(scopes)
		if err != nil {
			return err
		}
		if len(remaining) == 0 {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return errs.NewUncertain("ch.purge_quarantine.still_alive",
				slog.String("vm", vmID),
				slog.Int("live_pids", len(remaining)),
			)
		case <-ticker.C:
			for _, scopePath := range scopes {
				_ = killScope(scopePath)
			}
		}
	}
}

func killScope(scopePath string) error {
	// Open without O_CREATE so cgroup.kill is only written on kernels that expose it.
	if f, err := os.OpenFile(filepath.Join(scopePath, "cgroup.kill"), os.O_WRONLY, 0); err == nil {
		_, writeErr := f.WriteString("1")
		closeErr := f.Close()
		if writeErr == nil && closeErr == nil {
			return nil
		}
	}
	pids, err := readScopePIDs(scopePath)
	if err != nil {
		return err
	}
	for _, pid := range pids {
		if err := unix.Kill(pid, unix.SIGKILL); err != nil && !errors.Is(err, unix.ESRCH) {
			return errs.Uncertain(err, "ch.purge_quarantine.kill_pid",
				slog.String("scope", filepath.Base(scopePath)),
				slog.Int("pid", pid),
			)
		}
	}
	return nil
}

func (b *CloudHypervisor) removeEmptyScopes(vmID string) error {
	scopes, err := b.matchingScopes(vmID)
	if err != nil {
		return err
	}
	for _, scopePath := range scopes {
		pids, err := readScopePIDs(scopePath)
		if err != nil {
			return err
		}
		if len(pids) > 0 {
			return errs.NewUncertain("ch.purge_quarantine.scope_repopulated",
				slog.String("vm", vmID),
				slog.String("scope", filepath.Base(scopePath)),
			)
		}
		if err := os.Remove(scopePath); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}
