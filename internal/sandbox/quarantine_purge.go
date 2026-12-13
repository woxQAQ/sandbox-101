package sandbox

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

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

	return s.executeQuarantinePurge(ctx, quarantinePurgeParams{
		Kind:             types.QuarantineKindSandbox,
		ID:               sandboxID,
		Force:            force,
		VMs:              vms,
		TerminateSandbox: &row,
	})
}

type quarantinePurgeParams struct {
	Kind             string
	ID               string
	Force            bool
	VMs              []VMRecord
	TerminateSandbox *dbgen.Sandbox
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
		if err := s.revokeEgress(params.TerminateSandbox.ID); err != nil {
			return types.QuarantinePurgeResult{}, err
		}
	}

	if err := s.tombstoneAndRemoveQuarantinedVMs(ctx, params.VMs); err != nil {
		return types.QuarantinePurgeResult{}, err
	}
	retired, err := s.commitQuarantinePurge(ctx, params)
	if err != nil {
		return types.QuarantinePurgeResult{}, err
	}

	if retired != "" {
		s.cleanupRetired(ctx, retired)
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
		if err := storage.SafeRemoveTree(ctx, filepath.Join(s.dataDir, "vms"), s.quarantineVMDir(vm)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) commitQuarantinePurge(ctx context.Context, params quarantinePurgeParams) (string, error) {
	var retired string
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		txQ := dbgen.New(tx)
		for _, vm := range params.VMs {
			if err := store.RequireOne(txQ.DeleteVM(ctx, vm.ID)); err != nil {
				return err
			}
		}
		if params.TerminateSandbox == nil {
			return nil
		}
		sb, err := loadQuarantinedSandbox(ctx, txQ, params.TerminateSandbox.ID, "sandbox.quarantine.purge", "sandbox.quarantine.purge.sandbox_not_quarantined")
		if err != nil {
			return err
		}
		if err := store.RequireOne(txQ.MarkSandboxTerminated(ctx, dbgen.MarkSandboxTerminatedParams{
			LastError: "purged by administrator",
			ID:        sb.ID,
		})); err != nil {
			return err
		}
		id := sb.SuspendedSnapshotID.String
		marked, err := s.retireSnapshotIfUnusedInTx(ctx, tx, id, true)
		if marked {
			retired = id
		}
		return err
	})
	return retired, err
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
		result.ReleasedVCPUs += int64(vm.Shape.VCPUs)
	}
	return result
}

func (s *Service) ensureQuarantineVMsNotLive(ctx context.Context, vms []VMRecord) error {
	for _, vm := range vms {
		resource := vm.Resource(s.dataDir)
		if qb, ok := s.backend.(host.QuarantineBackend); ok {
			if obs := qb.InspectQuarantine(ctx, resource); obs.ProcessAlive {
				return errs.Fail(host.ErrConflict, "sandbox.quarantine.purge.live_vm", slog.String("vm", vm.ID))
			}
			continue
		}
		obs, err := s.backend.Inspect(ctx, resource)
		if err != nil {
			return err
		}
		if obs.Alive {
			return errs.Fail(host.ErrConflict, "sandbox.quarantine.purge.live_vm", slog.String("vm", vm.ID))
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

func (s *Service) purgeVMHost(ctx context.Context, vm VMRecord, force bool) error {
	resource := vm.Resource(s.dataDir)
	if qb, ok := s.backend.(host.QuarantineBackend); ok {
		return qb.PurgeQuarantine(ctx, resource, force)
	}
	return s.purgeVMFallback(ctx, vm, resource, force)
}

func (s *Service) purgeVMFallback(ctx context.Context, vm VMRecord, resource host.Resource, force bool) error {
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
