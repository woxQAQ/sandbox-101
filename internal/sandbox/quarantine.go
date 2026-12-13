package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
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
	end, err := s.beginMutation()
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

func (s *Service) quarantineVMDir(vm VMRecord) string {
	if vm.Directory != "" {
		return vm.Directory
	}
	return filepath.Join(s.dataDir, "vms", vm.ID)
}

func quarantineSandboxItem(row dbgen.Sandbox) types.QuarantineItem {
	createdAt, _ := time.Parse(time.RFC3339Nano, row.CreatedAt)
	item := types.QuarantineItem{
		Kind:       types.QuarantineKindSandbox,
		ID:         row.ID,
		State:      row.State,
		TenantID:   row.TenantID,
		VMID:       row.VmID,
		SnapshotID: row.SuspendedSnapshotID.String,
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
		HostVCPUs:         int64(vm.Shape.VCPUs),
		Reason:            vm.QuarantineReason,
		CreatedAt:         vm.CreatedAt,
	}
	if decErr != nil {
		item.MetadataError = decErr.Error()
	}
	return item, vm
}
