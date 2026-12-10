package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// Claim synchronously provisions a sandbox from either a published OCI image
// (cold start) or a published snapshot (warm pool first, then golden COW clone).
func (s *Service) Claim(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.SandboxDelivery, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.SandboxDelivery{}, errs.Fail(auth.ErrForbidden, "sandbox.claim")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer end()

	if (cmd.Image == "") == (cmd.SnapshotID == "") {
		return types.SandboxDelivery{}, errs.InvalidInput("sandbox.claim", "claim requires exactly one of image or snapshot_id")
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         types.ActionClaim,
		RejectDraining: true,
		Request:        canonicalClaimCommand(cmd),
	}, func(guard *idemGuard) (types.SandboxDelivery, error) {
		settings, err := s.prepareSettings(principal, cmd)
		if err != nil {
			return types.SandboxDelivery{}, err
		}
		params := claimParams{
			Principal: principal,
			Command:   cmd,
			Settings:  settings,
			Guard:     guard,
		}
		if cmd.SnapshotID != "" {
			return s.claimFromSnapshot(ctx, params)
		}
		return s.claimCold(ctx, params)
	})
}

type claimParams struct {
	Principal auth.Principal
	Command   types.Command
	Settings  Settings
	Guard     *idemGuard
}

type claimReserveParams struct {
	tenantID    string
	sandboxID   string
	tokenDigest string
	settings    Settings
	now         time.Time
	guard       *idemGuard
	imageDigest string
	shape       types.Shape
	snapshotID  string
	allowWarm   bool
}

type claimFinalizeParams struct {
	principal     auth.Principal
	sandboxID     string
	token         string
	vm            VMRecord
	settings      Settings
	resetIdentity bool
}

func (s *Service) claimCold(ctx context.Context, params claimParams) (types.SandboxDelivery, error) {
	principal, cmd, settings, guard := params.Principal, params.Command, params.Settings, params.Guard
	if err := validateShape(cmd.Shape); err != nil {
		return types.SandboxDelivery{}, err
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.dataDir, cmd.Image); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return types.SandboxDelivery{}, errs.Mark(err, ErrNotFound, "sandbox.claim_cold.load_image", slog.String("image", cmd.Image))
		}
		return types.SandboxDelivery{}, errs.Mark(err, ErrIncompatible, "sandbox.claim_cold.load_image", slog.String("image", cmd.Image))
	}

	sbID := newID("sb-")
	token, tokenDigest, err := s.issueSandboxToken(sbID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	now := time.Now().UTC()
	settings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
	settings.ActiveEpoch = s.epoch
	settings.ActiveRevision = 1

	vm, fromWarm, err := s.reserveColdClaim(ctx, claimReserveParams{
		tenantID:    principal.TenantID,
		sandboxID:   sbID,
		tokenDigest: tokenDigest,
		settings:    settings,
		now:         now,
		guard:       guard,
		imageDigest: cmd.Image,
		shape:       cmd.Shape,
	})
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	if !fromWarm {
		if err := s.startColdVM(ctx, vm); err != nil {
			s.rollbackFailedClaim(sbID, vm, err)
			return types.SandboxDelivery{}, err
		}
	}
	return s.finalizeClaimedSandbox(ctx, claimFinalizeParams{
		principal:     principal,
		sandboxID:     sbID,
		token:         token,
		vm:            vm,
		settings:      settings,
		resetIdentity: fromWarm,
	})
}

func (s *Service) reserveColdClaim(ctx context.Context, params claimReserveParams) (VMRecord, bool, error) {
	var (
		vm              VMRecord
		fromWarm        bool
		provisionSource = "cold"
	)
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if err := tenant.CheckBudget(ctx, tx, params.tenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: params.shape.DiskMiB,
		}); err != nil {
			return err
		}
		if warmVM, ok, warmErr := s.tryClaimWarmVMByImageInTx(ctx, tx, warmImageClaimParams{
			TenantID:    params.tenantID,
			ImageDigest: params.imageDigest,
			Shape:       params.shape,
			SandboxID:   params.sandboxID,
		}); warmErr != nil {
			return warmErr
		} else if ok {
			vm = warmVM
			fromWarm = true
			provisionSource = "warm"
		} else {
			var allocErr error
			vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:    params.tenantID,
				SandboxID:   params.sandboxID,
				Purpose:     "sandbox",
				ImageDigest: params.imageDigest,
				Shape:       params.shape,
				HostBytes:   runtimeHostBytes(params.shape),
			})
			if allocErr != nil {
				return allocErr
			}
		}
		if err := store.RequireOne(dbgen.New(tx).InsertSandbox(ctx, dbgen.InsertSandboxParams{
			ID:              params.sandboxID,
			TenantID:        params.tenantID,
			State:           types.StateProvisioning,
			VmID:            vm.ID,
			SnapshotID:      "",
			ImageDigest:     params.imageDigest,
			Vcpus:           int64(params.shape.VCPUs),
			MemoryMib:       params.shape.MemoryMiB,
			DiskMib:         params.shape.DiskMiB,
			ProvisionSource: provisionSource,
			CreationEpoch:   s.epoch,
			TokenDigest:     params.tokenDigest,
			Settings:        store.MarshalDoc(params.settings),
			ConfigRevision:  1,
			Fenced:          0,
			LastError:       "",
			CreatedAt:       params.now.Format(time.RFC3339Nano),
		})); err != nil {
			return err
		}
		params.guard.MarkMutated()
		return nil
	})
	return vm, fromWarm, err
}

func (s *Service) claimFromSnapshot(ctx context.Context, params claimParams) (types.SandboxDelivery, error) {
	principal, cmd, settings, guard := params.Principal, params.Command, params.Settings, params.Guard
	snap, manifest, releasePin, err := s.loadAndPinPublishedSnapshot(ctx, principal, cmd.SnapshotID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer releasePin()
	zeroShape := types.Shape{}
	if cmd.Shape != zeroShape && cmd.Shape != manifest.Shape {
		return types.SandboxDelivery{}, errs.InvalidInput("sandbox.claim_snapshot", "snapshot claim cannot override snapshot shape")
	}

	sbID := newID("sb-")
	token, tokenDigest, err := s.issueSandboxToken(sbID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	now := time.Now().UTC()
	settings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
	settings.ActiveEpoch = s.epoch
	settings.ActiveRevision = 1

	vm, fromWarm, err := s.reserveSnapshotClaim(ctx, claimReserveParams{
		tenantID:    principal.TenantID,
		sandboxID:   sbID,
		tokenDigest: tokenDigest,
		settings:    settings,
		now:         now,
		guard:       guard,
		imageDigest: manifest.Image,
		shape:       manifest.Shape,
		snapshotID:  snap.ID,
		allowWarm:   snap.SourceSandboxID == "",
	})
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	if !fromWarm {
		if err := s.startClonedVM(ctx, vm, snap, manifest); err != nil {
			s.rollbackFailedClaim(sbID, vm, err)
			return types.SandboxDelivery{}, err
		}
	}
	return s.finalizeClaimedSandbox(ctx, claimFinalizeParams{
		principal:     principal,
		sandboxID:     sbID,
		token:         token,
		vm:            vm,
		settings:      settings,
		resetIdentity: true,
	})
}

func (s *Service) reserveSnapshotClaim(ctx context.Context, params claimReserveParams) (VMRecord, bool, error) {
	var (
		vm              VMRecord
		fromWarm        bool
		provisionSource = "golden"
	)
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if err := tenant.CheckBudget(ctx, tx, params.tenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: params.shape.DiskMiB,
		}); err != nil {
			return err
		}
		if params.allowWarm {
			warmVM, ok, warmErr := s.tryClaimWarmVMInTx(ctx, tx, warmClaimParams{
				TenantID:   params.tenantID,
				Shape:      params.shape,
				SnapshotID: params.snapshotID,
				SandboxID:  params.sandboxID,
			})
			if warmErr != nil {
				return warmErr
			}
			if ok {
				vm = warmVM
				fromWarm = true
				provisionSource = "warm"
			}
		}
		if !fromWarm {
			var allocErr error
			vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:          params.tenantID,
				SandboxID:         params.sandboxID,
				Purpose:           "sandbox",
				ImageDigest:       params.imageDigest,
				Shape:             params.shape,
				BackingSnapshotID: params.snapshotID,
				HostBytes:         runtimeHostBytes(params.shape),
			})
			if allocErr != nil {
				return allocErr
			}
		}
		if err := store.RequireOne(dbgen.New(tx).InsertSandbox(ctx, dbgen.InsertSandboxParams{
			ID:              params.sandboxID,
			TenantID:        params.tenantID,
			State:           types.StateProvisioning,
			VmID:            vm.ID,
			SnapshotID:      "",
			ImageDigest:     params.imageDigest,
			Vcpus:           int64(params.shape.VCPUs),
			MemoryMib:       params.shape.MemoryMiB,
			DiskMib:         params.shape.DiskMiB,
			ProvisionSource: provisionSource,
			CreationEpoch:   s.epoch,
			TokenDigest:     params.tokenDigest,
			Settings:        store.MarshalDoc(params.settings),
			ConfigRevision:  1,
			Fenced:          0,
			LastError:       "",
			CreatedAt:       params.now.Format(time.RFC3339Nano),
		})); err != nil {
			return err
		}
		params.guard.MarkMutated()
		return nil
	})
	return vm, fromWarm, err
}

func (s *Service) rollbackFailedClaim(sandboxID string, vm VMRecord, cause error) {
	bg := context.Background()
	if revErr := s.revokeEgress(sandboxID); revErr != nil {
		slog.Warn("silo failed to revoke egress during claim rollback", "sandbox", sandboxID, errs.LogAttr(revErr))
	}
	if txErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		if _, err := dbgen.New(tx).MarkSandboxTerminated(bg, dbgen.MarkSandboxTerminatedParams{
			LastError: publicSandboxFailure(cause),
			ID:        sandboxID,
		}); err != nil {
			return err
		}
		_, err := dbgen.New(tx).MarkVMDeleting(bg, vm.ID)
		return err
	}); txErr != nil {
		slog.Warn("silo failed to record claim rollback in db", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(txErr))
	}
	if cleanErr := s.cleanupVM(bg, vm); cleanErr != nil {
		slog.Warn("silo deferred failed claim VM cleanup", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(cleanErr))
	}
}

func (s *Service) finalizeClaimedSandbox(ctx context.Context, params claimFinalizeParams) (types.SandboxDelivery, error) {
	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             params.vm,
		SandboxID:      params.sandboxID,
		TenantID:       params.principal.TenantID,
		Settings:       params.settings,
		ActiveRevision: params.settings.ActiveRevision,
		ResetIdentity:  params.resetIdentity,
	})
	if err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	if err := s.persistVMRunning(ctx, params.vm, params.settings.Policy.Mode, directPolicy); err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	settings := params.settings
	settings.Deadline = time.Now().UTC().Add(time.Duration(settings.TTLSeconds) * time.Second)
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
			VmID:     params.vm.ID,
			Settings: store.MarshalDoc(settings),
			ID:       params.sandboxID,
		}))
	}); err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	view, err := s.catalog.Get(ctx, params.principal, params.sandboxID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	return types.SandboxDelivery{
		Sandbox: view,
		Token:   params.token,
	}, nil
}

type warmClaimParams struct {
	TenantID   string
	Shape      types.Shape
	SnapshotID string
	SandboxID  string
}

type warmImageClaimParams struct {
	TenantID    string
	ImageDigest string
	Shape       types.Shape
	SandboxID   string
}

type warmClaimTarget struct {
	TenantID  string
	SandboxID string
}

// tryClaimWarmVMInTx claims the oldest ready warm VM matching (Shape, SnapshotID)
// inside the caller's write transaction.
func (s *Service) tryClaimWarmVMInTx(ctx context.Context, tx *sql.Tx, params warmClaimParams) (VMRecord, bool, error) {
	q := dbgen.New(tx)
	rows, err := q.ListWarmVMsForTarget(ctx, dbgen.ListWarmVMsForTargetParams{
		Vcpus:             int64(params.Shape.VCPUs),
		MemoryMib:         params.Shape.MemoryMiB,
		DiskMib:           params.Shape.DiskMiB,
		BackingSnapshotID: params.SnapshotID,
	})
	if err != nil {
		return VMRecord{}, false, err
	}
	return claimFirstReadyWarmVMInTx(ctx, q, rows, warmClaimTarget{
		TenantID:  params.TenantID,
		SandboxID: params.SandboxID,
	})
}

// tryClaimWarmVMByImageInTx claims the oldest ready warm VM matching
// (ImageDigest, Shape) backed by a public pool golden snapshot inside the
// caller's write transaction for cold-start claims.
func (s *Service) tryClaimWarmVMByImageInTx(ctx context.Context, tx *sql.Tx, params warmImageClaimParams) (VMRecord, bool, error) {
	q := dbgen.New(tx)
	rows, err := q.ListWarmVMsForImageShape(ctx, dbgen.ListWarmVMsForImageShapeParams{
		ImageDigest: params.ImageDigest,
		Vcpus:       int64(params.Shape.VCPUs),
		MemoryMib:   params.Shape.MemoryMiB,
		DiskMib:     params.Shape.DiskMiB,
	})
	if err != nil {
		return VMRecord{}, false, err
	}
	return claimFirstReadyWarmVMInTx(ctx, q, rows, warmClaimTarget{
		TenantID:  params.TenantID,
		SandboxID: params.SandboxID,
	})
}

func claimFirstReadyWarmVMInTx(ctx context.Context, q *dbgen.Queries, rows []dbgen.Vm, target warmClaimTarget) (VMRecord, bool, error) {
	for _, row := range rows {
		if row.State != "running" || row.SandboxID != "" {
			continue
		}
		affected, err := q.ClaimWarmVM(ctx, dbgen.ClaimWarmVMParams{
			TenantID:  target.TenantID,
			SandboxID: target.SandboxID,
			ID:        row.ID,
		})
		if err != nil {
			return VMRecord{}, false, err
		}
		if affected != 1 {
			continue
		}
		vm, err := decodeVMRow(row)
		if err != nil {
			return VMRecord{}, false, err
		}
		vm.Purpose = "sandbox"
		vm.TenantID = target.TenantID
		vm.SandboxID = target.SandboxID
		return vm, true, nil
	}
	return VMRecord{}, false, nil
}
