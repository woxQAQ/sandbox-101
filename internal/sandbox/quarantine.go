package sandbox

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
	end, err := s.beginMutation(false)
	if err != nil {
		return types.QuarantineReport{}, err
	}
	defer end()

	switch opts.Op {
	case types.QuarantineOpList:
		if opts.Kind != "" || opts.ID != "" || opts.Force {
			return types.QuarantineReport{}, errs.InvalidInput("sandbox.quarantine.list", "quarantine list takes no kind, id, or force option")
		}
		items, err := s.listQuarantined(ctx)
		if err != nil {
			return types.QuarantineReport{}, err
		}
		return types.QuarantineReport{
			Op:    types.QuarantineOpList,
			Items: items,
		}, nil
	case types.QuarantineOpInspect:
		if opts.Force {
			return types.QuarantineReport{}, errs.InvalidInput("sandbox.quarantine.inspect", "quarantine inspect does not accept force")
		}
		if err := validateQuarantineTarget(opts.Kind, opts.ID); err != nil {
			return types.QuarantineReport{}, err
		}
		item, err := s.inspectQuarantined(ctx, opts.Kind, opts.ID)
		if err != nil {
			return types.QuarantineReport{}, err
		}
		return types.QuarantineReport{
			Op:   types.QuarantineOpInspect,
			Item: &item,
		}, nil
	case types.QuarantineOpPurge:
		if err := validateQuarantineTarget(opts.Kind, opts.ID); err != nil {
			return types.QuarantineReport{}, err
		}
		result, err := s.purgeQuarantined(ctx, opts.Kind, opts.ID, opts.Force)
		if err != nil {
			return types.QuarantineReport{}, err
		}
		return types.QuarantineReport{
			Op:     types.QuarantineOpPurge,
			Purged: &result,
		}, nil
	default:
		return types.QuarantineReport{}, errs.InvalidInput("sandbox.quarantine", "quarantine op must be list, inspect, or purge")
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

func loadQuarantinedSandbox(ctx context.Context, q *dbgen.Queries, sandboxID, notFoundOp, notQuarantinedOp string) (dbgen.Sandbox, error) {
	row, err := q.GetSandbox(ctx, sandboxID)
	if errors.Is(err, sql.ErrNoRows) {
		return dbgen.Sandbox{}, errs.Fail(ErrNotFound, notFoundOp, slog.String("sandbox", sandboxID))
	}
	if err != nil {
		return dbgen.Sandbox{}, err
	}
	if row.State != types.StateQuarantined {
		return dbgen.Sandbox{}, errs.Fail(ErrConflict, notQuarantinedOp,
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	return row, nil
}

func collectAssociatedVMRows(ctx context.Context, q *dbgen.Queries, sb dbgen.Sandbox) ([]dbgen.Vm, error) {
	seen := map[string]bool{}
	var out []dbgen.Vm
	addRow := func(vmRow dbgen.Vm) {
		if seen[vmRow.ID] {
			return
		}
		seen[vmRow.ID] = true
		out = append(out, vmRow)
	}
	if sb.VmID != "" {
		vmRow, err := q.GetVM(ctx, sb.VmID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if err == nil {
			addRow(vmRow)
		}
	}
	extra, err := q.ListQuarantinedVMsBySandbox(ctx, sb.ID)
	if err != nil {
		return nil, err
	}
	for _, vmRow := range extra {
		addRow(vmRow)
	}
	return out, nil
}

func (s *Service) findAssociatedQuarantinedVMs(ctx context.Context, q *dbgen.Queries, sb dbgen.Sandbox) ([]VMRecord, error) {
	rows, err := collectAssociatedVMRows(ctx, q, sb)
	if err != nil {
		return nil, err
	}
	out := make([]VMRecord, 0, len(rows))
	for _, vmRow := range rows {
		vm, _ := vmRecordFromRow(vmRow)
		out = append(out, vm)
	}
	return out, nil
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

	vm, _ := vmRecordFromRow(row)
	return s.executeQuarantinePurge(ctx, quarantinePurgeParams{
		Kind:             types.QuarantineKindVM,
		ID:               vm.ID,
		Force:            force,
		VMs:              []VMRecord{vm},
		TerminateSandbox: terminateSandbox,
		SleepSnap:        sleepSnap,
	})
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
	row, err := loadQuarantinedSandbox(ctx, q, sandboxID, "sandbox.quarantine.purge", "sandbox.quarantine.purge.sandbox_not_quarantined")
	if err != nil {
		return types.QuarantinePurgeResult{}, err
	}
	vms, err := s.collectVMsForSandboxPurge(ctx, q, row)
	if err != nil {
		return types.QuarantinePurgeResult{}, err
	}
	// Lock all associated VMs in deterministic ID order (lifecycle -> config -> vm)
	// and hold vmLocks through the final WriteTx.
	slices.SortFunc(vms, func(a, b VMRecord) int {
		return cmp.Compare(a.ID, b.ID)
	})
	for _, vm := range vms {
		unlockVM := s.vmLocks.Lock(vm.ID)
		defer unlockVM()
	}
	sleepSnap := s.loadUnpublishedSleepSnapshot(ctx, q, row.SnapshotID)

	return s.executeQuarantinePurge(ctx, quarantinePurgeParams{
		Kind:             types.QuarantineKindSandbox,
		ID:               sandboxID,
		Force:            force,
		VMs:              vms,
		TerminateSandbox: &row,
		SleepSnap:        sleepSnap,
	})
}

type quarantinePurgeParams struct {
	Kind             string
	ID               string
	Force            bool
	VMs              []VMRecord
	TerminateSandbox *dbgen.Sandbox
	SleepSnap        *dbgen.Snapshot
}

// executeQuarantinePurge performs quarantine teardown while the caller holds
// lifecycleLocks -> configLocks -> vmLocks for every VM in params.VMs. When force
// is false, all VMs are checked for liveness before touching connections, egress
// bindings, directories, or database state.
func (s *Service) executeQuarantinePurge(ctx context.Context, params quarantinePurgeParams) (types.QuarantinePurgeResult, error) {
	if !params.Force {
		if err := s.ensureQuarantineVMsNotLive(ctx, params.VMs); err != nil {
			return types.QuarantinePurgeResult{}, err
		}
	}

	for _, vm := range params.VMs {
		if err := s.purgeVMHost(ctx, vm, params.Force); err != nil {
			return types.QuarantinePurgeResult{}, err
		}
	}

	if params.TerminateSandbox != nil {
		if s.connections != nil {
			s.connections.CloseSandboxConnections(params.TerminateSandbox.ID)
		}
		if err := s.activations.RevokeEgressBinding(params.TerminateSandbox.ID); err != nil {
			return types.QuarantinePurgeResult{}, err
		}
	}

	if err := s.tombstoneAndRemoveQuarantinedVMs(ctx, params.VMs); err != nil {
		return types.QuarantinePurgeResult{}, err
	}
	if err := s.commitQuarantinePurge(ctx, params); err != nil {
		return types.QuarantinePurgeResult{}, err
	}

	if params.SleepSnap != nil {
		if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), *params.SleepSnap); err != nil {
			slog.Warn("silo deferred purged sleep snapshot cleanup", "snapshot", params.SleepSnap.ID, errs.LogAttr(err))
		}
	}

	return buildQuarantinePurgeResult(params), nil
}

// tombstoneAndRemoveQuarantinedVMs marks every VM deleting before removing its
// directory so a crash mid-cleanup leaves durable deleting tombstones instead of
// orphan stopped VMs.
func (s *Service) tombstoneAndRemoveQuarantinedVMs(ctx context.Context, vms []VMRecord) error {
	if len(vms) == 0 {
		return nil
	}
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		txQ := dbgen.New(tx)
		for _, vm := range vms {
			if _, err := txQ.MarkVMDeleting(ctx, vm.ID); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, vm := range vms {
		if err := storage.SafeRemoveTree(ctx, filepath.Join(s.stateDir, "vms"), s.quarantineVMDir(vm)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) commitQuarantinePurge(ctx context.Context, params quarantinePurgeParams) error {
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		txQ := dbgen.New(tx)
		for _, vm := range params.VMs {
			if err := store.RequireOne(txQ.DeleteVM(ctx, vm.ID)); err != nil {
				return err
			}
		}
		if params.TerminateSandbox != nil {
			if err := store.RequireOne(txQ.MarkSandboxTerminated(ctx, dbgen.MarkSandboxTerminatedParams{
				LastError: "purged by administrator",
				ID:        params.TerminateSandbox.ID,
			})); err != nil {
				return err
			}
		}
		if params.SleepSnap != nil {
			if _, err := txQ.MarkSnapshotDeleting(ctx, params.SleepSnap.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

func buildQuarantinePurgeResult(params quarantinePurgeParams) types.QuarantinePurgeResult {
	result := types.QuarantinePurgeResult{
		Kind:   params.Kind,
		ID:     params.ID,
		Forced: params.Force,
	}
	if params.TerminateSandbox != nil {
		result.TerminatedSandboxID = params.TerminateSandbox.ID
	}
	for _, vm := range params.VMs {
		result.RemovedVMIDs = append(result.RemovedVMIDs, vm.ID)
		result.ReleasedBytes += vm.HostBytes
		result.ReleasedMemoryMiB += vm.HostMemoryMiB
		result.ReleasedVCPUs += vm.HostVCPUs
	}
	return result
}

func (s *Service) ensureQuarantineVMsNotLive(ctx context.Context, vms []VMRecord) error {
	for _, vm := range vms {
		resource := vm.Resource(s.stateDir)
		if qb, ok := s.backend.(hosttypes.QuarantineBackend); ok {
			if obs := qb.InspectQuarantine(ctx, resource); obs.ProcessAlive {
				return errs.Fail(hosttypes.ErrConflict, "sandbox.quarantine.purge.live_vm", slog.String("vm", vm.ID))
			}
			continue
		}
		obs, err := s.backend.Inspect(ctx, resource)
		if err != nil {
			return err
		}
		if obs.Alive {
			return errs.Fail(hosttypes.ErrConflict, "sandbox.quarantine.purge.live_vm", slog.String("vm", vm.ID))
		}
	}
	return nil
}

func (s *Service) collectVMsForSandboxPurge(ctx context.Context, q *dbgen.Queries, sb dbgen.Sandbox) ([]VMRecord, error) {
	rows, err := collectAssociatedVMRows(ctx, q, sb)
	if err != nil {
		return nil, err
	}
	out := make([]VMRecord, 0, len(rows))
	for _, vmRow := range rows {
		if !isQuarantinedVMRow(vmRow) && vmRow.State != "stopped" && vmRow.State != "deleting" {
			return nil, errs.Fail(ErrConflict, "sandbox.quarantine.purge.vm_not_purgeable",
				slog.String("sandbox", sb.ID),
				slog.String("vm", vmRow.ID),
				slog.String("state", vmRow.State),
			)
		}
		vm, _ := vmRecordFromRow(vmRow)
		out = append(out, vm)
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

func (s *Service) purgeVMHost(ctx context.Context, vm VMRecord, force bool) error {
	resource := vm.Resource(s.stateDir)
	if qb, ok := s.backend.(hosttypes.QuarantineBackend); ok {
		return qb.PurgeQuarantine(ctx, resource, force)
	}
	return s.purgeVMFallback(ctx, vm, resource, force)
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
