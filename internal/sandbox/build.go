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

// CreateTemplate synchronously boots a temporary build VM from a published OCI
// image, optionally runs a warmup command, quiesces the guest via
// PrepareTemplate, captures and publishes a tenant template, and tears down the
// build VM.
func (s *Service) CreateTemplate(
	ctx context.Context,
	principal auth.Principal,
	key string,
	req types.CreateTemplateRequest,
) (types.Template, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Template{}, errs.Fail(auth.ErrForbidden, "sandbox.create_template")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Template{}, err
	}
	defer end()

	if err := s.validateCreateTemplate(ctx, req); err != nil {
		return types.Template{}, err
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         idemActionTemplateCreate,
		RejectDraining: true,
		Request:        req,
	}, func(guard *idemGuard) (types.Template, error) {
		return s.executeCreateTemplate(ctx, principal.TenantID, req, guard)
	})
}

func (s *Service) validateCreateTemplate(ctx context.Context, req types.CreateTemplateRequest) error {
	if req.Image == "" {
		return errs.InvalidInput("sandbox.create_template", "template requires image")
	}
	if err := validateShape(req.Shape); err != nil {
		return err
	}
	if err := validateSnapshotTTL(req.TTLSeconds); err != nil {
		return err
	}
	if s.guest == nil {
		return errs.Fail(ErrIncompatible, "sandbox.create_template.guest_unavailable")
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.dataDir, req.Image); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return errs.Mark(err, ErrNotFound, "sandbox.create_template.load_image", slog.String("image", req.Image))
		}
		return errs.Mark(err, ErrIncompatible, "sandbox.create_template.load_image", slog.String("image", req.Image))
	}
	return nil
}

func (s *Service) executeCreateTemplate(
	ctx context.Context,
	tenantID string,
	req types.CreateTemplateRequest,
	guard *idemGuard,
) (types.Template, error) {
	vm, err := s.allocateBuildVM(ctx, tenantID, req, guard)
	if err != nil {
		return types.Template{}, err
	}
	defer func() {
		bg := context.Background()
		if cleanErr := s.markVMDeletingAndCleanup(bg, vm); cleanErr != nil {
			slog.Warn("silo deferred build VM cleanup", "vm", vm.ID, errs.LogAttr(cleanErr))
		}
	}()

	if err := s.prepareBuildTemplate(ctx, vm, req.Warmup); err != nil {
		return types.Template{}, err
	}

	captured, err := s.captureVM(ctx, captureParams{
		VM:              vm,
		TenantID:        tenantID,
		SourceSandboxID: "",
		Kind:            snapshot.KindTemplate,
		Published:       true,
		TTLSeconds:      req.TTLSeconds,
		CheckQuota:      true,
		ResumeAfter:     false,
	})
	if err != nil {
		return types.Template{}, err
	}
	defer captured.ReleasePin()
	return projectTemplate(captured.Snapshot, captured.Manifest), nil
}

func (s *Service) allocateBuildVM(
	ctx context.Context,
	tenantID string,
	req types.CreateTemplateRequest,
	guard *idemGuard,
) (VMRecord, error) {
	var vm VMRecord
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		// Reserve slot + disk for the build VM plus final template storage.
		if err := tenant.CheckBudget(ctx, tx, tenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: req.Shape.DiskMiB + snapshotStorageMiB(req.Shape),
		}); err != nil {
			return err
		}
		var allocErr error
		vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
			TenantID:    tenantID,
			Purpose:     "build",
			ImageDigest: req.Image,
			Shape:       req.Shape,
			HostBytes:   runtimeHostBytes(req.Shape),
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
