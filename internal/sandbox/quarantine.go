package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/storage"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// QuarantineCounts returns the current count of quarantined sandboxes and VMs
// (including deleting VMs that still carry a quarantine reason).
func QuarantineCounts(ctx context.Context, db store.DBTX) (int, int, error) {
	row, err := dbgen.New(db).CountQuarantinedObjects(ctx)
	if err != nil {
		return 0, 0, err
	}
	return int(row.Sandboxes), int(row.Vms), nil
}

// ManageQuarantine lists, inspects, or safely purges quarantined sandboxes and
// VMs on behalf of the local node administrator. It remains available while the
// node is draining so operators can reclaim quarantined capacity before shutdown.
func (s *Service) ManageQuarantine(ctx context.Context, principal auth.Principal, opts types.QuarantineOptions) (types.QuarantineReport, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.QuarantineReport{}, errs.Fail(auth.ErrForbidden, "sandbox.quarantine")
	}
	if err := validateQuarantineOptions(opts); err != nil {
		return types.QuarantineReport{}, err
	}
	end, err := s.beginMutation(false)
	if err != nil {
		return types.QuarantineReport{}, err
	}
	defer end()

	switch opts.Op {
	case types.QuarantineOpList:
		items, err := s.listQuarantined(ctx)
		if err != nil {
			return types.QuarantineReport{}, err
		}
		return types.QuarantineReport{
			Op:    types.QuarantineOpList,
			Items: items,
		}, nil
	case types.QuarantineOpInspect:
		item, err := s.inspectQuarantined(ctx, opts.Kind, opts.ID)
		if err != nil {
			return types.QuarantineReport{}, err
		}
		return types.QuarantineReport{
			Op:   types.QuarantineOpInspect,
			Item: &item,
		}, nil
	case types.QuarantineOpPurge:
		result, err := s.purgeQuarantined(ctx, opts.Kind, opts.ID, opts.Force)
		if err != nil {
			return types.QuarantineReport{}, err
		}
		return types.QuarantineReport{
			Op:     types.QuarantineOpPurge,
			Purged: &result,
		}, nil
	default:
		return types.QuarantineReport{}, errs.InvalidInput("sandbox.quarantine", "unsupported quarantine operation")
	}
}

func validateQuarantineOptions(opts types.QuarantineOptions) error {
	switch opts.Op {
	case types.QuarantineOpList:
		if opts.Kind != "" || opts.ID != "" || opts.Force {
			return errs.InvalidInput("sandbox.quarantine.list", "quarantine list takes no kind, id, or force option")
		}
		return nil
	case types.QuarantineOpInspect:
		if opts.Force {
			return errs.InvalidInput("sandbox.quarantine.inspect", "quarantine inspect does not accept force")
		}
		return validateQuarantineTarget(opts.Kind, opts.ID)
	case types.QuarantineOpPurge:
		return validateQuarantineTarget(opts.Kind, opts.ID)
	default:
		return errs.InvalidInput("sandbox.quarantine", "quarantine op must be list, inspect, or purge")
	}
}

func validateQuarantineTarget(kind, id string) error {
	if kind != types.QuarantineKindSandbox && kind != types.QuarantineKindVM {
		return errs.InvalidInput("sandbox.quarantine.target", "quarantine kind must be sandbox or vm")
	}
	if id == "" {
		return errs.InvalidInput("sandbox.quarantine.target", "quarantine id is required")
	}
	return nil
}

func isQuarantinedVMRow(row dbgen.Vm) bool {
	return row.State == types.StateQuarantined || (row.State == "deleting" && row.QuarantineReason != "")
}

func (s *Service) listQuarantined(ctx context.Context) ([]types.QuarantineItem, error) {
	q := dbgen.New(s.database)
	sbs, err := q.ListSandboxesByState(ctx, types.StateQuarantined)
	if err != nil {
		return nil, err
	}
	vms, err := q.ListQuarantinedVMs(ctx)
	if err != nil {
		return nil, err
	}
	items := make([]types.QuarantineItem, 0, len(sbs)+len(vms))
	for _, row := range sbs {
		items = append(items, quarantineSandboxItem(row))
	}
	for _, row := range vms {
		item, _ := quarantineVMItem(row)
		items = append(items, item)
	}
	return items, nil
}

func (s *Service) inspectQuarantined(ctx context.Context, kind, id string) (types.QuarantineItem, error) {
	q := dbgen.New(s.database)
	switch kind {
	case types.QuarantineKindSandbox:
		row, err := q.GetSandbox(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			return types.QuarantineItem{}, errs.Fail(ErrNotFound, "sandbox.quarantine.inspect", slog.String("sandbox", id))
		}
		if err != nil {
			return types.QuarantineItem{}, err
		}
		if row.State != types.StateQuarantined {
			return types.QuarantineItem{}, errs.Fail(ErrConflict, "sandbox.quarantine.inspect.not_quarantined",
				slog.String("sandbox", id),
				slog.String("state", row.State),
			)
		}
		item := quarantineSandboxItem(row)
		if vm, ok, vmErr := s.findAssociatedQuarantinedVM(ctx, q, row); vmErr != nil {
			return types.QuarantineItem{}, vmErr
		} else if ok {
			if item.VMID == "" {
				item.VMID = vm.ID
			}
			hostState := s.inspectQuarantinedVMHost(ctx, vm)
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

func (s *Service) findAssociatedQuarantinedVM(ctx context.Context, q *dbgen.Queries, sb dbgen.Sandbox) (VMRecord, bool, error) {
	if sb.VmID != "" {
		vmRow, err := q.GetVM(ctx, sb.VmID)
		if err == nil {
			vm, _ := vmRecordFromRow(vmRow)
			return vm, true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return VMRecord{}, false, err
		}
	}
	vms, err := q.ListQuarantinedVMsBySandbox(ctx, sb.ID)
	if err != nil || len(vms) == 0 {
		return VMRecord{}, false, err
	}
	vm, _ := vmRecordFromRow(vms[0])
	return vm, true, nil
}

func (s *Service) inspectQuarantinedVMHost(ctx context.Context, vm VMRecord) types.QuarantineHostState {
	dir := s.quarantineVMDir(vm)
	dirExists := false
	if _, err := os.Stat(dir); err == nil {
		dirExists = true
	}
	resource := vm.Resource(s.stateDir)
	if qb, ok := s.backend.(hosttypes.QuarantineBackend); ok {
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

func (s *Service) purgeQuarantined(ctx context.Context, kind, id string, force bool) (types.QuarantinePurgeResult, error) {
	switch kind {
	case types.QuarantineKindVM:
		return s.purgeQuarantinedVM(ctx, id, force)
	case types.QuarantineKindSandbox:
		return s.purgeQuarantinedSandbox(ctx, id, force)
	default:
		return types.QuarantinePurgeResult{}, errs.InvalidInput("sandbox.quarantine.purge", "quarantine kind must be sandbox or vm")
	}
}

func (s *Service) purgeQuarantinedVM(ctx context.Context, vmID string, force bool) (types.QuarantinePurgeResult, error) {
	initial, err := dbgen.New(s.database).GetVM(ctx, vmID)
	if errors.Is(err, sql.ErrNoRows) {
		return types.QuarantinePurgeResult{}, errs.Fail(ErrNotFound, "sandbox.quarantine.purge", slog.String("vm", vmID))
	}
	if err != nil {
		return types.QuarantinePurgeResult{}, err
	}

	// Preserve lock hierarchy: lifecycleLocks -> configLocks -> vmLocks.
	if initial.SandboxID != "" {
		unlockLife := s.lifecycleLocks.Lock(initial.SandboxID)
		defer unlockLife()
		unlockCfg := s.configLocks.Lock(initial.SandboxID)
		defer unlockCfg()
	}
	unlockVM := s.vmLocks.Lock(vmID)
	defer unlockVM()

	q := dbgen.New(s.database)
	row, err := q.GetVM(ctx, vmID)
	if errors.Is(err, sql.ErrNoRows) {
		return types.QuarantinePurgeResult{}, errs.Fail(ErrNotFound, "sandbox.quarantine.purge", slog.String("vm", vmID))
	}
	if err != nil {
		return types.QuarantinePurgeResult{}, err
	}
	if !isQuarantinedVMRow(row) {
		return types.QuarantinePurgeResult{}, errs.Fail(ErrConflict, "sandbox.quarantine.purge.vm_not_quarantined",
			slog.String("vm", vmID),
			slog.String("state", row.State),
		)
	}

	var terminateSandbox *dbgen.Sandbox
	var sleepSnap *dbgen.Snapshot
	if row.SandboxID != "" {
		sbRow, sbErr := q.GetSandbox(ctx, row.SandboxID)
		if sbErr != nil && !errors.Is(sbErr, sql.ErrNoRows) {
			return types.QuarantinePurgeResult{}, sbErr
		}
		if sbErr == nil {
			if err := validateSandboxForVMPurge(sbRow, vmID); err != nil {
				return types.QuarantinePurgeResult{}, err
			}
			if sbRow.State == types.StateQuarantined && (sbRow.VmID == vmID || sbRow.VmID == "") {
				terminateSandbox = &sbRow
				sleepSnap = s.loadUnpublishedSleepSnapshot(ctx, q, sbRow.SnapshotID)
			}
		}
	}

	if terminateSandbox != nil {
		if s.connections != nil {
			s.connections.CloseSandboxConnections(terminateSandbox.ID)
		}
		if err := s.activations.RevokeEgressBinding(terminateSandbox.ID); err != nil {
			return types.QuarantinePurgeResult{}, err
		}
	}

	vm, _ := vmRecordFromRow(row)
	if err := s.purgeVMHostAndDir(ctx, vm, force); err != nil {
		return types.QuarantinePurgeResult{}, err
	}

	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		txQ := dbgen.New(tx)
		if err := store.RequireOne(txQ.DeleteQuarantinedVM(ctx, vm.ID)); err != nil {
			return err
		}
		if terminateSandbox != nil {
			if err := store.RequireOne(txQ.MarkSandboxTerminated(ctx, dbgen.MarkSandboxTerminatedParams{
				LastError: "purged by administrator",
				ID:        terminateSandbox.ID,
			})); err != nil {
				return err
			}
		}
		if sleepSnap != nil {
			_, _ = txQ.MarkSnapshotDeleting(ctx, sleepSnap.ID)
		}
		return nil
	}); err != nil {
		return types.QuarantinePurgeResult{}, err
	}

	if sleepSnap != nil {
		if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), *sleepSnap); err != nil {
			slog.Warn("silo deferred purged sleep snapshot cleanup", "snapshot", sleepSnap.ID, errs.LogAttr(err))
		}
	}

	result := types.QuarantinePurgeResult{
		Kind:              types.QuarantineKindVM,
		ID:                vm.ID,
		Forced:            force,
		RemovedVMIDs:      []string{vm.ID},
		ReleasedBytes:     vm.HostBytes,
		ReleasedMemoryMiB: vm.HostMemoryMiB,
		ReleasedVCPUs:     vm.HostVCPUs,
	}
	if terminateSandbox != nil {
		result.TerminatedSandboxID = terminateSandbox.ID
	}
	return result, nil
}

func validateSandboxForVMPurge(sb dbgen.Sandbox, vmID string) error {
	switch sb.State {
	case types.StateQuarantined, types.StateTerminated, types.StateFailed:
		return nil
	default:
		return errs.Fail(ErrConflict, "sandbox.quarantine.purge.active_sandbox",
			slog.String("vm", vmID),
			slog.String("sandbox", sb.ID),
			slog.String("state", sb.State),
		)
	}
}

func (s *Service) purgeQuarantinedSandbox(ctx context.Context, sandboxID string, force bool) (types.QuarantinePurgeResult, error) {
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	q := dbgen.New(s.database)
	row, err := q.GetSandbox(ctx, sandboxID)
	if errors.Is(err, sql.ErrNoRows) {
		return types.QuarantinePurgeResult{}, errs.Fail(ErrNotFound, "sandbox.quarantine.purge", slog.String("sandbox", sandboxID))
	}
	if err != nil {
		return types.QuarantinePurgeResult{}, err
	}
	if row.State != types.StateQuarantined {
		return types.QuarantinePurgeResult{}, errs.Fail(ErrConflict, "sandbox.quarantine.purge.sandbox_not_quarantined",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}

	vms, err := s.collectVMsForSandboxPurge(ctx, q, row)
	if err != nil {
		return types.QuarantinePurgeResult{}, err
	}
	sleepSnap := s.loadUnpublishedSleepSnapshot(ctx, q, row.SnapshotID)

	if s.connections != nil {
		s.connections.CloseSandboxConnections(sandboxID)
	}
	if err := s.activations.RevokeEgressBinding(sandboxID); err != nil {
		return types.QuarantinePurgeResult{}, err
	}

	for _, vm := range vms {
		if err := s.purgeVMLocked(ctx, vm, force); err != nil {
			return types.QuarantinePurgeResult{}, err
		}
	}

	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		txQ := dbgen.New(tx)
		if err := store.RequireOne(txQ.MarkSandboxTerminated(ctx, dbgen.MarkSandboxTerminatedParams{
			LastError: "purged by administrator",
			ID:        sandboxID,
		})); err != nil {
			return err
		}
		for _, vm := range vms {
			if _, err := txQ.MarkVMDeleting(ctx, vm.ID); err != nil {
				return err
			}
			if _, err := txQ.DeleteVM(ctx, vm.ID); err != nil {
				return err
			}
		}
		if sleepSnap != nil {
			_, _ = txQ.MarkSnapshotDeleting(ctx, sleepSnap.ID)
		}
		return nil
	}); err != nil {
		return types.QuarantinePurgeResult{}, err
	}

	if sleepSnap != nil {
		if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), *sleepSnap); err != nil {
			slog.Warn("silo deferred purged sleep snapshot cleanup", "sandbox", sandboxID, "snapshot", sleepSnap.ID, errs.LogAttr(err))
		}
	}

	result := types.QuarantinePurgeResult{
		Kind:                types.QuarantineKindSandbox,
		ID:                  sandboxID,
		Forced:              force,
		TerminatedSandboxID: sandboxID,
	}
	for _, vm := range vms {
		result.RemovedVMIDs = append(result.RemovedVMIDs, vm.ID)
		result.ReleasedBytes += vm.HostBytes
		result.ReleasedMemoryMiB += vm.HostMemoryMiB
		result.ReleasedVCPUs += vm.HostVCPUs
	}
	return result, nil
}

func (s *Service) collectVMsForSandboxPurge(ctx context.Context, q *dbgen.Queries, sb dbgen.Sandbox) ([]VMRecord, error) {
	seen := map[string]bool{}
	var out []VMRecord
	appendRow := func(vmRow dbgen.Vm) error {
		if seen[vmRow.ID] {
			return nil
		}
		if !isQuarantinedVMRow(vmRow) && vmRow.State != "stopped" && vmRow.State != "deleting" {
			return errs.Fail(ErrConflict, "sandbox.quarantine.purge.vm_not_purgeable",
				slog.String("sandbox", sb.ID),
				slog.String("vm", vmRow.ID),
				slog.String("state", vmRow.State),
			)
		}
		vm, _ := vmRecordFromRow(vmRow)
		seen[vm.ID] = true
		out = append(out, vm)
		return nil
	}
	if sb.VmID != "" {
		vmRow, err := q.GetVM(ctx, sb.VmID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if err == nil {
			if err := appendRow(vmRow); err != nil {
				return nil, err
			}
		}
	}
	extra, err := q.ListQuarantinedVMsBySandbox(ctx, sb.ID)
	if err != nil {
		return nil, err
	}
	for _, vmRow := range extra {
		if err := appendRow(vmRow); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Service) loadUnpublishedSleepSnapshot(ctx context.Context, q *dbgen.Queries, snapshotID string) *dbgen.Snapshot {
	if snapshotID == "" {
		return nil
	}
	loaded, err := q.GetSnapshot(ctx, snapshotID)
	if err != nil || loaded.Published != 0 {
		return nil
	}
	return &loaded
}

func (s *Service) purgeVMLocked(ctx context.Context, vm VMRecord, force bool) error {
	unlock := s.vmLocks.Lock(vm.ID)
	defer unlock()
	return s.purgeVMHostAndDir(ctx, vm, force)
}

func (s *Service) purgeVMHostAndDir(ctx context.Context, vm VMRecord, force bool) error {
	resource := vm.Resource(s.stateDir)
	if qb, ok := s.backend.(hosttypes.QuarantineBackend); ok {
		if err := qb.PurgeQuarantine(ctx, resource, force); err != nil {
			return err
		}
	} else {
		if err := s.purgeVMFallback(ctx, vm, resource, force); err != nil {
			return err
		}
	}
	return storage.SafeRemoveTree(ctx, filepath.Join(s.stateDir, "vms"), s.quarantineVMDir(vm))
}

func (s *Service) purgeVMFallback(ctx context.Context, vm VMRecord, resource hosttypes.Resource, force bool) error {
	obs, err := s.backend.Inspect(ctx, resource)
	if err != nil {
		return err
	}
	if obs.Alive {
		if !force {
			return errs.Fail(ErrConflict, "sandbox.quarantine.purge.live_vm", slog.String("vm", vm.ID))
		}
		_ = s.backend.SetNetworkEnabled(ctx, resource, false)
		if err := s.backend.Stop(ctx, resource); err != nil {
			return err
		}
		after, err := s.backend.Inspect(ctx, resource)
		if err != nil {
			return err
		}
		if after.Alive {
			return errs.NewUncertain("sandbox.quarantine.purge.still_alive", slog.String("vm", vm.ID))
		}
	}
	return s.backend.Remove(ctx, resource)
}

func (s *Service) quarantineVMDir(vm VMRecord) string {
	if vm.Directory != "" {
		return vm.Directory
	}
	return filepath.Join(s.stateDir, "vms", vm.ID)
}

func quarantineSandboxItem(row dbgen.Sandbox) types.QuarantineItem {
	createdAt, _ := time.Parse(time.RFC3339Nano, row.CreatedAt)
	item := types.QuarantineItem{
		Kind:       types.QuarantineKindSandbox,
		ID:         row.ID,
		State:      row.State,
		TenantID:   row.TenantID,
		VMID:       row.VmID,
		SnapshotID: row.SnapshotID,
		Reason:     row.QuarantineReason,
		CreatedAt:  createdAt,
	}
	_, present, err := store.UnmarshalDoc[Settings](row.Settings)
	if err != nil {
		item.MetadataError = err.Error()
	} else if !present {
		item.MetadataError = "empty sandbox settings"
	}
	return item
}

func quarantineVMItem(row dbgen.Vm) (types.QuarantineItem, VMRecord) {
	vm, decErr := vmRecordFromRow(row)
	item := types.QuarantineItem{
		Kind:              types.QuarantineKindVM,
		ID:                vm.ID,
		State:             vm.State,
		TenantID:          vm.TenantID,
		SandboxID:         vm.SandboxID,
		BackingSnapshotID: vm.BackingSnapshotID,
		Purpose:           vm.Purpose,
		Slot:              vm.Slot,
		Directory:         vm.Directory,
		HostBytes:         vm.HostBytes,
		HostMemoryMiB:     vm.HostMemoryMiB,
		HostVCPUs:         vm.HostVCPUs,
		Reason:            vm.QuarantineReason,
		CreatedAt:         vm.CreatedAt,
	}
	if decErr != nil {
		item.MetadataError = decErr.Error()
	}
	return item, vm
}
