package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/types"
)

const maxVMSlots = 32767

// VMRecord is the decoded database representation of one physical VM.
type VMRecord struct {
	ID                string
	Slot              int
	TenantID          string
	SandboxID         string
	Purpose           string
	State             string
	Instance          string
	Directory         string
	ImageDigest       string
	Shape             types.Shape
	HostBytes         int64
	HostMemoryMiB     int64
	BackingSnapshotID string
	MemoryPath        string
	NetworkMode       string
	NetworkPolicy     *host.NetworkPolicy
	QuarantineReason  string
	CreatedAt         time.Time
}

// Resource builds the explicit host execution resource for vm under stateDir.
func (vm VMRecord) Resource(stateDir string) host.Resource {
	imageDir := filepath.Join(stateDir, "images", strings.TrimPrefix(vm.ImageDigest, "sha256:"))
	disk := filepath.Join(vm.Directory, "disks", "upper.raw")
	restoreDir := ""
	if vm.MemoryPath != "" {
		restoreDir = filepath.Dir(vm.MemoryPath)
		disk = filepath.Join(filepath.Dir(restoreDir), "disk.raw")
	}
	return host.Resource{
		VMID:         vm.ID,
		Instance:     vm.Instance,
		Dir:          vm.Directory,
		Disk:         disk,
		RunDir:       filepath.Join(vm.Directory, "runs", vm.Instance),
		RestoreDir:   restoreDir,
		ImageDir:     imageDir,
		NetworkToken: "net-" + strings.TrimPrefix(vm.ID, "vm-"),
		Slot:         vm.Slot,
		Config: host.Config{
			Image: vm.ImageDigest,
			Shape: vm.Shape,
		},
	}
}

func decodeVMRow(row dbgen.Vm) (VMRecord, error) {
	vm, err := vmRecordFromRow(row)
	if err != nil {
		return VMRecord{}, err
	}
	return vm, nil
}

// vmRecordFromRow populates structural VM columns even when optional JSON
// metadata (network_policy) is corrupted, returning any decode error alongside
// the usable record for teardown and quarantine inspection.
func vmRecordFromRow(row dbgen.Vm) (VMRecord, error) {
	createdAt, _ := time.Parse(time.RFC3339Nano, row.CreatedAt)
	var netPolicy *host.NetworkPolicy
	var decodeErr error
	if len(row.NetworkPolicy) > 0 {
		var p host.NetworkPolicy
		if err := json.Unmarshal(row.NetworkPolicy, &p); err != nil {
			decodeErr = fmt.Errorf("decode vm %s network policy: %w", row.ID, err)
		} else {
			netPolicy = &p
		}
	}
	return VMRecord{
		ID:          row.ID,
		Slot:        int(row.Slot),
		TenantID:    row.TenantID,
		SandboxID:   row.SandboxID,
		Purpose:     row.Purpose,
		State:       row.State,
		Instance:    row.Instance,
		Directory:   row.Directory,
		ImageDigest: row.ImageDigest,
		Shape: types.Shape{
			VCPUs:     int(row.Vcpus),
			MemoryMiB: row.MemoryMib,
			DiskMiB:   row.DiskMib,
		},
		HostBytes:         row.HostBytes,
		HostMemoryMiB:     row.HostMemoryMib,
		BackingSnapshotID: row.BackingSnapshotID,
		MemoryPath:        row.MemoryPath,
		NetworkMode:       row.NetworkMode,
		NetworkPolicy:     netPolicy,
		QuarantineReason:  row.QuarantineReason,
		CreatedAt:         createdAt,
	}, decodeErr
}

func validateShape(shape types.Shape) error {
	if shape.VCPUs < 1 || shape.VCPUs > 64 || shape.MemoryMiB < 64 || shape.MemoryMiB > 262144 || shape.DiskMiB < 16 || shape.DiskMiB > 1048576 {
		return errs.InvalidInput("sandbox.shape", "shape dimensions out of bounds")
	}
	return nil
}

func runtimeHostBytes(shape types.Shape) int64 {
	return (shape.DiskMiB << 20) + (64 << 20)
}

func runtimeHostMemoryMiB(shape types.Shape) int64 {
	return shape.MemoryMiB + 64
}

type vmAllocParams struct {
	TenantID          string
	SandboxID         string
	Purpose           string
	ImageDigest       string
	Shape             types.Shape
	BackingSnapshotID string
	MemoryPath        string
	HostBytes         int64
}

// validateVMAllocation enforces the purpose-specific ownership contract of a vms
// row. Allocation is the only insert path, so the check lives here rather than
// in the schema.
func validateVMAllocation(params vmAllocParams) error {
	switch params.Purpose {
	case "warm":
		if params.TenantID != "" || params.SandboxID != "" || params.BackingSnapshotID == "" {
			return errs.InvalidInput("sandbox.allocate_vm", "warm VM requires no tenant or sandbox and a backing snapshot")
		}
	case "build":
		if params.SandboxID != "" {
			return errs.InvalidInput("sandbox.allocate_vm", "build VM must not belong to a sandbox")
		}
	case "sandbox":
		if params.TenantID == "" {
			return errs.InvalidInput("sandbox.allocate_vm", "sandbox VM requires a tenant")
		}
	default:
		return errs.InvalidInput("sandbox.allocate_vm", "unknown VM purpose")
	}
	return nil
}

// allocateVMInTx checks host memory/vCPU/disk capacity, picks the lowest free
// slot in 1..32767, and inserts a durable vms row in state='creating'.
func (s *Service) allocateVMInTx(ctx context.Context, tx *sql.Tx, params vmAllocParams) (VMRecord, error) {
	if err := validateVMAllocation(params); err != nil {
		return VMRecord{}, err
	}
	if err := s.checkHostBudgetInTx(ctx, tx, HostBound{
		Bytes:     params.HostBytes,
		MemoryMiB: runtimeHostMemoryMiB(params.Shape),
		CPUs:      int64(params.Shape.VCPUs),
	}); err != nil {
		return VMRecord{}, err
	}
	slot, err := allocateSlotInTx(ctx, tx)
	if err != nil {
		return VMRecord{}, err
	}
	vmID := newID("vm-")
	instance := newID("run-")
	dir := filepath.Join(s.dataDir, "vms", vmID)
	memPath := params.MemoryPath
	if params.BackingSnapshotID != "" && memPath == "" {
		opID := newID("op-")
		memPath = filepath.Join(dir, "versions", opID, "restore", "memory-ranges")
	}
	now := time.Now().UTC()
	if err := store.RequireOne(dbgen.New(tx).InsertVM(ctx, dbgen.InsertVMParams{
		ID:                vmID,
		Slot:              int64(slot),
		TenantID:          params.TenantID,
		SandboxID:         params.SandboxID,
		Purpose:           params.Purpose,
		State:             "creating",
		Instance:          instance,
		Directory:         dir,
		ImageDigest:       params.ImageDigest,
		Vcpus:             int64(params.Shape.VCPUs),
		MemoryMib:         params.Shape.MemoryMiB,
		DiskMib:           params.Shape.DiskMiB,
		HostBytes:         params.HostBytes,
		HostMemoryMib:     runtimeHostMemoryMiB(params.Shape),
		BackingSnapshotID: params.BackingSnapshotID,
		MemoryPath:        memPath,
		NetworkMode:       types.PolicyModeNone,
		NetworkPolicy:     nil,
		QuarantineReason:  "",
		CreatedAt:         now.Format(time.RFC3339Nano),
	})); err != nil {
		return VMRecord{}, err
	}
	return VMRecord{
		ID:                vmID,
		Slot:              slot,
		TenantID:          params.TenantID,
		SandboxID:         params.SandboxID,
		Purpose:           params.Purpose,
		State:             "creating",
		Instance:          instance,
		Directory:         dir,
		ImageDigest:       params.ImageDigest,
		Shape:             params.Shape,
		HostBytes:         params.HostBytes,
		HostMemoryMiB:     runtimeHostMemoryMiB(params.Shape),
		BackingSnapshotID: params.BackingSnapshotID,
		MemoryPath:        memPath,
		NetworkMode:       types.PolicyModeNone,
		CreatedAt:         now,
	}, nil
}

func (s *Service) checkHostBudgetInTx(ctx context.Context, tx *sql.Tx, need HostBound) error {
	held, err := HostUsage(ctx, tx)
	if err != nil {
		return err
	}
	if held.MemoryMiB+need.MemoryMiB > s.capacity.MaxMemoryMiB {
		return errs.Fail(ErrCapacityExhausted, "sandbox.host_budget.memory",
			slog.Int64("held_mib", held.MemoryMiB),
			slog.Int64("need_mib", need.MemoryMiB),
			slog.Int64("limit_mib", s.capacity.MaxMemoryMiB),
		)
	}
	if held.CPUs+need.CPUs > int64(s.capacity.MaxVCPUs) {
		return errs.Fail(ErrCapacityExhausted, "sandbox.host_budget.vcpus",
			slog.Int64("held", held.CPUs),
			slog.Int64("need", need.CPUs),
			slog.Int("limit", s.capacity.MaxVCPUs),
		)
	}
	if need.Bytes > 0 {
		freeBytes, err := fsx.FreeBytes(s.dataDir)
		if err != nil {
			return err
		}
		if !held.FitsDisk(freeBytes, s.capacity.SafetyBytes, need.Bytes) {
			return errs.Fail(ErrCapacityExhausted, "sandbox.host_budget.disk",
				slog.Int64("need_bytes", need.Bytes),
				slog.Int64("free_bytes", freeBytes),
			)
		}
	}
	return nil
}

func allocateSlotInTx(ctx context.Context, tx *sql.Tx) (int, error) {
	used, err := dbgen.New(tx).ListUsedSlots(ctx)
	if err != nil {
		return 0, err
	}
	candidate := 1
	for _, slot := range used {
		if int(slot) < candidate {
			continue
		}
		if int(slot) == candidate {
			candidate++
			continue
		}
		break
	}
	if candidate > maxVMSlots {
		return 0, errs.Fail(ErrCapacityExhausted, "sandbox.allocate_slot", slog.Int("max_slots", maxVMSlots))
	}
	return candidate, nil
}

// startColdVM validates host config and starts a fresh VM from cold disk
// through the host Prepare -> Launch -> Boot -> Agent pipeline. Callers must
// verify the published image manifest before reserving DB rows.
func (s *Service) startColdVM(ctx context.Context, vm VMRecord) error {
	resource := vm.Resource(s.dataDir)
	if err := s.backend.ValidateHostConfig(ctx, resource.Config); err != nil {
		return errs.Mark(err, ErrIncompatible, "sandbox.start_cold.validate_host_config", slog.String("vm", vm.ID))
	}
	if err := s.fault("vm.prepare"); err != nil {
		return err
	}
	if err := s.backend.Prepare(ctx, resource); err != nil {
		return err
	}
	if err := s.fault("vm.launch"); err != nil {
		return err
	}
	if err := s.backend.Launch(ctx, resource, false); err != nil {
		return err
	}
	if err := s.fault("vm.boot"); err != nil {
		return err
	}
	if err := s.backend.Boot(ctx, resource, false); err != nil {
		return err
	}
	if err := s.backend.Agent(ctx, resource, false); err != nil {
		return err
	}
	return s.backend.SetNetworkEnabled(ctx, resource, false)
}

// startClonedVM pins snapshotID, verifies its manifest and sealed on-disk files,
// materializes COW clone inputs into vm.Directory/versions/<op>, and boots the restored VM.
func (s *Service) startClonedVM(ctx context.Context, vm VMRecord, snap dbgen.Snapshot, manifest SnapshotManifest) error {
	releasePin := s.snapshots.Pin(snap.ID)
	defer releasePin()

	if err := s.validateCloneInputs(ctx, vm, snap, manifest); err != nil {
		return err
	}
	if err := s.materializeCloneInputs(ctx, vm, snap, manifest); err != nil {
		return err
	}
	return s.bootClonedVM(ctx, vm.Resource(s.dataDir))
}

func (s *Service) validateCloneInputs(ctx context.Context, vm VMRecord, snap dbgen.Snapshot, manifest SnapshotManifest) error {
	if !manifest.HasGuestFeature(snapshot.GuestFeatureWorkloadFreezer) {
		return errs.Fail(ErrIncompatible, "sandbox.start_cloned.missing_workload_freezer",
			slog.String("snapshot", snap.ID),
		)
	}
	if manifest.Compatibility != s.backend.Compatibility() {
		return errs.Fail(ErrIncompatible, "sandbox.start_cloned.compatibility",
			slog.String("snapshot", snap.ID),
			slog.String("snapshot_compat", manifest.Compatibility),
			slog.String("host_compat", s.backend.Compatibility()),
		)
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.dataDir, manifest.Image); err != nil {
		return errs.Mark(err, ErrIncompatible, "sandbox.start_cloned.load_image",
			slog.String("snapshot", snap.ID),
			slog.String("image", manifest.Image),
		)
	}
	resource := vm.Resource(s.dataDir)
	if err := s.backend.ValidateHostConfig(ctx, resource.Config); err != nil {
		return errs.Mark(err, ErrIncompatible, "sandbox.start_cloned.validate_host_config", slog.String("vm", vm.ID))
	}
	if err := storage.VerifyRestoreSourceIdentity(storage.SnapshotSource{
		Path:        s.snapshots.Dir(snap.ID),
		Directory:   manifest.Directory,
		Files:       manifest.Files,
		FileStats:   manifest.FileStats,
		MemoryBytes: uint64(manifest.Shape.MemoryMiB) << 20,
	}); err != nil {
		return errs.Mark(err, ErrIncompatible, "sandbox.start_cloned.verify_snapshot", slog.String("snapshot", snap.ID))
	}
	return nil
}

func (s *Service) materializeCloneInputs(ctx context.Context, vm VMRecord, snap dbgen.Snapshot, manifest SnapshotManifest) error {
	if err := os.MkdirAll(filepath.Join(s.dataDir, "vms"), 0o700); err != nil {
		return err
	}
	resource := vm.Resource(s.dataDir)
	opID := filepath.Base(filepath.Dir(resource.RestoreDir))
	boundary, err := storage.PrepareClone(storage.RestorePreparation{
		Resource:    resource,
		OperationID: opID,
		Source:      s.snapshots.Dir(snap.ID),
		Digests:     manifest.Files,
		FileStats:   manifest.FileStats,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = boundary.Close()
	}()
	for _, name := range storage.RestoreFileNames() {
		if err := ctx.Err(); err != nil {
			return err
		}
		reflinked, err := boundary.CopyFileReflink(name)
		if err != nil {
			return err
		}
		if name == "disk.raw" && !reflinked {
			s.cloneReflinkWarnOnce.Do(func() {
				slog.Warn(
					"silo clone disk fell back from reflink to sparse copy; use XFS (reflink=1) or Btrfs for COW disk clones",
					"vm", vm.ID,
					"snapshot", snap.ID,
				)
			})
		}
		if name != "memory-ranges" {
			if err := boundary.PublishFile(name); err != nil {
				return err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return boundary.SyncMaterials()
}

func (s *Service) bootClonedVM(ctx context.Context, resource host.Resource) error {
	if err := s.fault("vm.clone.prepare"); err != nil {
		return err
	}
	if err := s.backend.Prepare(ctx, resource); err != nil {
		return err
	}
	if err := s.fault("vm.clone.launch"); err != nil {
		return err
	}
	if err := s.backend.Launch(ctx, resource, true); err != nil {
		return err
	}
	if err := s.backend.Boot(ctx, resource, true); err != nil {
		return err
	}
	if err := s.backend.Agent(ctx, resource, true); err != nil {
		return err
	}
	return s.backend.SetNetworkEnabled(ctx, resource, false)
}

func marshalNetworkPolicy(directPolicy *host.NetworkPolicy) ([]byte, error) {
	if directPolicy == nil {
		return nil, nil
	}
	return json.Marshal(directPolicy)
}

func updateVMRunningInTx(ctx context.Context, q *dbgen.Queries, vm VMRecord, networkMode string, directPolicy *host.NetworkPolicy) error {
	policyBlob, err := marshalNetworkPolicy(directPolicy)
	if err != nil {
		return err
	}
	return store.RequireOne(q.UpdateVMRunning(ctx, dbgen.UpdateVMRunningParams{
		MemoryPath:    vm.MemoryPath,
		NetworkMode:   networkMode,
		NetworkPolicy: policyBlob,
		ID:            vm.ID,
	}))
}

func (s *Service) persistVMRunning(ctx context.Context, vm VMRecord, networkMode string, directPolicy *host.NetworkPolicy) error {
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return updateVMRunningInTx(ctx, dbgen.New(tx), vm, networkMode, directPolicy)
	})
}

func (s *Service) persistVMNetwork(ctx context.Context, vmID, networkMode string, directPolicy *host.NetworkPolicy) error {
	policyBlob, err := marshalNetworkPolicy(directPolicy)
	if err != nil {
		return err
	}
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateVMNetwork(ctx, dbgen.UpdateVMNetworkParams{
			NetworkMode:   networkMode,
			NetworkPolicy: policyBlob,
			ID:            vmID,
		}))
	})
}

// markVMDeletingAndCleanup transitions vm to state='deleting' and attempts
// immediate physical teardown + row deletion. If teardown fails (e.g., ErrUnknown
// from host inspection), the tombstone remains for GC to retry safely.
func (s *Service) markVMDeletingAndCleanup(ctx context.Context, vm VMRecord) error {
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).MarkVMDeleting(ctx, vm.ID)
		return err
	}); err != nil {
		return err
	}
	return s.cleanupVM(ctx, vm)
}

// cleanupVM inspects, stops, tears down network/runtime resources, removes the
// VM directory safely, and deletes the DB tombstone. Uncertain host observations
// (ErrUnknown) stop cleanup immediately without deleting files or DB state.
func (s *Service) cleanupVM(ctx context.Context, vm VMRecord) error {
	unlock := s.vmLocks.Lock(vm.ID)
	defer unlock()

	resource := vm.Resource(s.dataDir)
	obs, err := s.backend.Inspect(ctx, resource)
	if err != nil {
		return err
	}
	if obs.Alive {
		_ = s.backend.SetNetworkEnabled(ctx, resource, false)
		if vm.NetworkMode == types.PolicyModeDirect {
			if netBackend, ok := s.backend.(host.NetworkPolicyBackend); ok {
				_ = netBackend.InstallNetworkPolicy(ctx, resource, nil)
			}
		}
		if err := s.backend.Stop(ctx, resource); err != nil {
			return err
		}
		after, err := s.backend.Inspect(ctx, resource)
		if err != nil {
			return err
		}
		if after.Alive {
			return errs.NewUncertain("sandbox.cleanup_vm.still_alive", slog.String("vm", vm.ID))
		}
	}
	if err := s.backend.Remove(ctx, resource); err != nil {
		return err
	}
	if err := storage.SafeRemoveTree(ctx, filepath.Join(s.dataDir, "vms"), vm.Directory); err != nil {
		return err
	}
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).DeleteVM(ctx, vm.ID)
		return err
	})
}
