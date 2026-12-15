package sandbox

import (
	"context"
	"database/sql"
	"log/slog"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// CreateTemplate boots a temporary VM from an OCI image, runs any requested
// warmup, quiesces the guest and captures the template before tearing down the VM.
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

	if err := s.validateCreateTemplate(req); err != nil {
		return types.Template{}, err
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         idemActionTemplateCreate,
		RejectDraining: true,
		Request:        req,
	}, func(guard *idemGuard) (types.Template, error) {
		digest, err := s.resolveImage(ctx, principal.TenantID, req.Image)
		if err != nil {
			return types.Template{}, err
		}
		req.Image = digest
		return s.executeCreateTemplate(ctx, principal.TenantID, req, guard)
	})
}

func (s *Service) validateCreateTemplate(req types.CreateTemplateRequest) error {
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

	var template types.Template
	captured, err := s.captureVM(ctx, captureParams{
		VM:       vm,
		TenantID: tenantID,
		Adopt: func(tx *sql.Tx, snap dbgen.Snapshot) error {
			var err error
			template, err = insertTemplate(ctx, dbgen.New(tx), snap, req.TTLSeconds)
			return err
		},
		ResumeAfter: false,
	})
	if err != nil {
		return types.Template{}, err
	}
	defer captured.ReleasePin()
	return template, nil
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
	if _, err := s.guest.Activate(ctx, resource, host.GuestActivation{
		SandboxID:     vm.ID,
		Hostname:      vm.ID,
		ResetIdentity: false,
		KeepFrozen:    false,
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
