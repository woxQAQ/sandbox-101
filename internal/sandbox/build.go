package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/guest"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/types"
)

// Build synchronously boots a temporary build VM from a published OCI image,
// optionally runs a keyed warmup command, quiesces the guest via PrepareTemplate,
// captures and publishes a golden snapshot, and tears down the build VM.
func (s *Service) Build(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.Checkpoint, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Checkpoint{}, errs.ErrForbidden
	}
	end, err := s.beginMutation(false)
	if err != nil {
		return types.Checkpoint{}, err
	}
	defer end()

	if cmd.Image == "" {
		return types.Checkpoint{}, errs.InvalidInput("build requires image")
	}
	if err := validateShape(cmd.Shape); err != nil {
		return types.Checkpoint{}, err
	}
	if s.guest == nil {
		return types.Checkpoint{}, fmt.Errorf("%w: guest agent unavailable", errs.ErrIncompatible)
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.stateDir, cmd.Image); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return types.Checkpoint{}, fmt.Errorf("%w: image %s not found", errs.ErrNotFound, cmd.Image)
		}
		return types.Checkpoint{}, fmt.Errorf("%w: image %s invalid: %v", errs.ErrIncompatible, cmd.Image, err)
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         types.ActionBuild,
		RejectDraining: true,
		Request:        cmd,
	}, func() (types.Checkpoint, error) {
		var vm VMRecord
		if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
			// Reserve slot + disk for the build VM plus final snapshot storage.
			if err := tenant.CheckBudget(ctx, tx, principal.TenantID, tenant.Usage{
				Slots:      1,
				StorageMiB: cmd.Shape.DiskMiB + snapshotStorageMiB(cmd.Shape),
			}); err != nil {
				return err
			}
			var allocErr error
			vm, allocErr = s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:    principal.TenantID,
				Purpose:     "build",
				Generation:  1,
				ImageDigest: cmd.Image,
				Shape:       cmd.Shape,
				HostBytes:   runtimeHostBytes(cmd.Shape),
			})
			return allocErr
		}); err != nil {
			return types.Checkpoint{}, err
		}

		defer func() {
			bg := context.Background()
			if cleanErr := s.markVMDeletingAndCleanup(bg, vm); cleanErr != nil {
				slog.Warn("haven deferred build VM cleanup", "vm", vm.ID, "error", cleanErr)
			}
		}()

		if err := s.startColdVM(ctx, vm); err != nil {
			return types.Checkpoint{}, err
		}
		if err := s.persistVMRunning(ctx, vm, types.PolicyModeNone, nil); err != nil {
			return types.Checkpoint{}, err
		}

		resource := vm.Resource(s.stateDir)
		if err := s.guest.Activate(ctx, resource, guest.Activation{
			SandboxID:     vm.ID,
			Hostname:      vm.ID,
			ResetIdentity: false,
			Env:           map[string]string{},
			Network:       types.PolicyModeNone,
		}); err != nil {
			return types.Checkpoint{}, err
		}
		if err := s.guest.Info(ctx, resource); err != nil {
			return types.Checkpoint{}, err
		}
		if cmd.Warmup != "" {
			if err := s.guest.Exec(ctx, resource, "build-"+vm.ID, cmd.Warmup); err != nil {
				return types.Checkpoint{}, err
			}
		}
		if err := s.guest.PrepareTemplate(ctx, resource); err != nil {
			return types.Checkpoint{}, err
		}

		captured, err := s.captureVM(ctx, captureParams{
			VM:              vm,
			TenantID:        principal.TenantID,
			SourceSandboxID: "",
			Published:       true,
			CheckQuota:      false,
			ResumeAfter:     false,
		})
		if err != nil {
			return types.Checkpoint{}, err
		}
		defer captured.ReleasePin()
		return projectCheckpoint(captured.Snapshot)
	})
}
