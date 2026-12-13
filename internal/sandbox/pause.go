package sandbox

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Pause captures the running sandbox, records its suspension and tears down the VM.
func (s *Service) Pause(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	expectedDeadline time.Time,
) (types.Sandbox, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.Sandbox{}, errs.Fail(auth.ErrForbidden, "sandbox.pause")
	}
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.pause", "pause requires sandbox_id")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  idemActionPause,
		Request: struct {
			SandboxID        string    `json:"sandbox_id"`
			ExpectedDeadline time.Time `json:"expected_deadline"`
		}{sandboxID, expectedDeadline},
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.pauseLocked(ctx, pauseParams{
			Principal:        principal,
			SandboxID:        sandboxID,
			ExpectedDeadline: expectedDeadline,
			Guard:            guard,
		})
	})
}

type pauseParams struct {
	Principal        auth.Principal
	SandboxID        string
	ExpectedDeadline time.Time
	Guard            *idemGuard
}

func (s *Service) pauseLocked(ctx context.Context, params pauseParams) (types.Sandbox, error) {
	principal, sandboxID, expectedDeadline, guard := params.Principal, params.SandboxID, params.ExpectedDeadline, params.Guard
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State != types.StateRunning || row.VmID == "" {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.pause.not_running",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
	if row.Fenced != 0 {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.pause.fenced", slog.String("sandbox", sandboxID))
	}
	if !expectedDeadline.IsZero() && !settings.Deadline.Equal(expectedDeadline) {
		return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.pause.deadline_changed", slog.String("sandbox", sandboxID))
	}
	vm, err := s.loadVM(ctx, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}

	captured, err := s.captureVM(ctx, captureParams{
		VM:       vm,
		TenantID: row.TenantID,
		Adopt: func(tx *sql.Tx, snap dbgen.Snapshot) error {
			settings.PausedUntil = time.Now().UTC().Add(s.pausedTTL)
			settings.ActiveEpoch = ""
			settings.ActiveRevision++
			q := dbgen.New(tx)
			if err := store.RequireOne(q.UpdateSandboxPaused(ctx, dbgen.UpdateSandboxPausedParams{
				SuspendedSnapshotID: sql.NullString{
					String: snap.ID,
					Valid:  true,
				},
				Settings: store.MarshalDoc(settings),
				ID:       sandboxID,
				TenantID: snap.TenantID,
				VmID:     vm.ID,
			})); err != nil {
				return err
			}
			return store.RequireOne(q.MarkVMDeleting(ctx, vm.ID))
		},
		PauseDeadline: settings.Deadline,
		ResumeAfter:   false,
		Guard:         guard,
	})
	if err != nil {
		return types.Sandbox{}, err
	}
	captured.ReleasePin()

	if s.connections != nil {
		s.connections.CloseSandboxConnections(sandboxID)
	}
	revErr := s.revokeEgress(sandboxID)
	if revErr != nil {
		slog.Warn("silo failed to revoke egress after pause commit", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(revErr))
	}

	// Best-effort immediate teardown; any failure leaves the VM deleting for GC.
	if err := s.cleanupVM(context.WithoutCancel(ctx), vm); err != nil {
		slog.Warn("silo deferred paused VM cleanup", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(err))
	} else if revErr != nil {
		_ = s.revokeEgress(sandboxID)
	}

	return s.catalog.Get(ctx, principal, sandboxID)
}
