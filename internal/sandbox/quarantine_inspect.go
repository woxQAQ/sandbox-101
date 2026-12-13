package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

func (s *Service) inspectQuarantined(ctx context.Context, kind, id string) (types.QuarantineItem, error) {
	q := dbgen.New(s.database)
	switch kind {
	case types.QuarantineKindSandbox:
		row, err := loadQuarantinedSandbox(ctx, q, id, "sandbox.quarantine.inspect", "sandbox.quarantine.inspect.not_quarantined")
		if err != nil {
			return types.QuarantineItem{}, err
		}
		item := quarantineSandboxItem(row)
		vms, vmErr := s.findAssociatedQuarantinedVMs(ctx, q, row)
		if vmErr != nil {
			return types.QuarantineItem{}, vmErr
		}
		if len(vms) > 0 {
			if item.VMID == "" {
				item.VMID = vms[0].ID
			}
			hostState := s.inspectQuarantinedVMsHost(ctx, vms)
			item.Host = &hostState
		}
		return item, nil

	case types.QuarantineKindVM:
		row, err := q.GetVM(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			return types.QuarantineItem{}, errs.Fail(ErrNotFound, "sandbox.quarantine.inspect", slog.String("vm", id))
		}
		if err != nil {
			return types.QuarantineItem{}, err
		}
		if !isQuarantinedVMRow(row) {
			return types.QuarantineItem{}, errs.Fail(ErrConflict, "sandbox.quarantine.inspect.not_quarantined",
				slog.String("vm", id),
				slog.String("state", row.State),
			)
		}
		item, vm := quarantineVMItem(row)
		hostState := s.inspectQuarantinedVMHost(ctx, vm)
		item.Host = &hostState
		return item, nil

	default:
		return types.QuarantineItem{}, errs.InvalidInput("sandbox.quarantine.inspect", "quarantine kind must be sandbox or vm")
	}
}

func (s *Service) inspectQuarantinedVMsHost(ctx context.Context, vms []VMRecord) types.QuarantineHostState {
	if len(vms) == 1 {
		return s.inspectQuarantinedVMHost(ctx, vms[0])
	}
	var merged types.QuarantineHostState
	var inspectErrs, netErrs []string
	for _, vm := range vms {
		st := s.inspectQuarantinedVMHost(ctx, vm)
		merged.DirectoryExists = merged.DirectoryExists || st.DirectoryExists
		merged.ProcessAlive = merged.ProcessAlive || st.ProcessAlive
		merged.NetworkPresent = merged.NetworkPresent || st.NetworkPresent
		merged.LivePIDs = append(merged.LivePIDs, st.LivePIDs...)
		merged.CgroupScopes = append(merged.CgroupScopes, st.CgroupScopes...)
		if st.InspectError != "" {
			inspectErrs = append(inspectErrs, vm.ID+": "+st.InspectError)
		}
		if st.NetworkError != "" {
			netErrs = append(netErrs, vm.ID+": "+st.NetworkError)
		}
	}
	if len(merged.LivePIDs) > 0 {
		slices.Sort(merged.LivePIDs)
		merged.LivePIDs = slices.Compact(merged.LivePIDs)
	}
	if len(merged.CgroupScopes) > 0 {
		slices.Sort(merged.CgroupScopes)
		merged.CgroupScopes = slices.Compact(merged.CgroupScopes)
	}
	if len(inspectErrs) > 0 {
		merged.InspectError = strings.Join(inspectErrs, "; ")
	}
	if len(netErrs) > 0 {
		merged.NetworkError = strings.Join(netErrs, "; ")
	}
	return merged
}

func (s *Service) inspectQuarantinedVMHost(ctx context.Context, vm VMRecord) types.QuarantineHostState {
	dir := s.quarantineVMDir(vm)
	dirExists := false
	if _, err := os.Stat(dir); err == nil {
		dirExists = true
	}
	resource := vm.Resource(s.dataDir)
	if qb, ok := s.backend.(host.QuarantineBackend); ok {
		obs := qb.InspectQuarantine(ctx, resource)
		return types.QuarantineHostState{
			DirectoryExists: dirExists,
			ProcessAlive:    obs.ProcessAlive,
			InspectError:    obs.InspectError,
			LivePIDs:        obs.LivePIDs,
			CgroupScopes:    obs.CgroupScopes,
			NetworkPresent:  obs.NetworkPresent,
			NetworkError:    obs.NetworkError,
		}
	}
	obs, err := s.backend.Inspect(ctx, resource)
	state := types.QuarantineHostState{
		DirectoryExists: dirExists,
		ProcessAlive:    obs.Alive,
		NetworkPresent:  obs.Network,
	}
	if obs.Alive && obs.PID > 0 {
		state.LivePIDs = []int{obs.PID}
	}
	if err != nil {
		state.InspectError = err.Error()
	}
	return state
}
