package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/guest"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// Build synchronously boots a temporary build VM from a published OCI image,
// optionally runs a warmup command, quiesces the guest via PrepareTemplate,
// captures and publishes a golden snapshot, and tears down the build VM.
func (s *Service) Build(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.Checkpoint, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Checkpoint{}, errs.Fail(auth.ErrForbidden, "sandbox.build")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Checkpoint{}, err
	}
	defer end()

	if err := s.validateBuildCommand(ctx, cmd); err != nil {
		return types.Checkpoint{}, err
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         types.ActionBuild,
		RejectDraining: true,
		Request:        cmd,
	}, func(guard *idemGuard) (types.Checkpoint, error) {
		return s.executeBuild(ctx, principal.TenantID, cmd, guard)
	})
}

func (s *Service) validateBuildCommand(ctx context.Context, cmd types.Command) error {
	if cmd.Image == "" {
		return errs.InvalidInput("sandbox.build", "build requires image")
	}
	if err := validateShape(cmd.Shape); err != nil {
		return err
	}
	if err := validateSnapshotTTL(cmd.TTLSeconds); err != nil {
		return err
	}
	if s.guest == nil {
		return errs.Fail(ErrIncompatible, "sandbox.build.guest_unavailable")
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.dataDir, cmd.Image); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return errs.Mark(err, ErrNotFound, "sandbox.build.load_image", slog.String("image", cmd.Image))
		}
		return errs.Mark(err, ErrIncompatible, "sandbox.build.load_image", slog.String("image", cmd.Image))
	}
	return nil
}

func (s *Service) executeBuild(ctx context.Context, tenantID string, cmd types.Command, guard *idemGuard) (types.Checkpoint, error) {
	vm, err := s.allocateBuildVM(ctx, tenantID, cmd, guard)
	if err != nil {
		return types.Checkpoint{}, err
	}
	defer func() {
		bg := context.Background()
		if cleanErr := s.markVMDeletingAndCleanup(bg, vm); cleanErr != nil {
			slog.Warn("silo deferred build VM cleanup", "vm", vm.ID, errs.LogAttr(cleanErr))
		}
	}()

	if err := s.prepareBuildTemplate(ctx, vm, cmd.Warmup); err != nil {
		return types.Checkpoint{}, err
	}

	captured, err := s.captureVM(ctx, captureParams{
		VM:              vm,
		TenantID:        tenantID,
		SourceSandboxID: "",
		Kind:            snapshot.KindSnapshot,
		Published:       true,
		TTLSeconds:      cmd.TTLSeconds,
		CheckQuota:      true,
		ResumeAfter:     false,
	})
	if err != nil {
		return types.Checkpoint{}, err
	}
	defer captured.ReleasePin()
	return projectCheckpoint(captured.Snapshot, captured.Manifest), nil
}

func (s *Service) allocateBuildVM(ctx context.Context, tenantID string, cmd types.Command, guard *idemGuard) (VMRecord, error) {
	var vm VMRecord
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		// Reserve slot + disk for the build VM plus final snapshot storage.
		if err := tenant.CheckBudget(ctx, tx, tenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: cmd.Shape.DiskMiB + snapshotStorageMiB(cmd.Shape),
		}); err != nil {
			return err
		}
		var allocErr error
		vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:    tenantID,
			Purpose:     "build",
			ImageDigest: cmd.Image,
			Shape:       cmd.Shape,
			HostBytes:   runtimeHostBytes(cmd.Shape),
		})
		if allocErr != nil {
			return allocErr
		}
		guard.MarkMutated()
		return nil
	})
	return vm, err
}

func (s *Service) prepareBuildTemplate(ctx context.Context, vm VMRecord, warmup string) error {
	if err := s.startColdVM(ctx, vm); err != nil {
		return err
	}
	if err := s.persistVMRunning(ctx, vm, types.PolicyModeNone, nil); err != nil {
		return err
	}

	resource := vm.Resource(s.dataDir)
	if err := s.guest.Activate(ctx, resource, guest.Activation{
		SandboxID:     vm.ID,
		Hostname:      vm.ID,
		ResetIdentity: false,
		Env:           map[string]string{},
		Network:       types.PolicyModeNone,
	}); err != nil {
		return err
	}
	if err := s.guest.Info(ctx, resource); err != nil {
		return err
	}
	if warmup != "" {
		if err := s.guest.Exec(ctx, resource, warmup); err != nil {
			return err
		}
	}
	return s.guest.PrepareTemplate(ctx, resource)
}
