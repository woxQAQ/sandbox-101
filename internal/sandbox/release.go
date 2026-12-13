package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Release terminates a sandbox, revokes its connections and egress binding, and
// releases its VM and suspension reference. A non-zero expectedDeadline
// makes release succeed only while that lease deadline still holds.
func (s *Service) Release(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	expectedDeadline time.Time,
) (types.Sandbox, error) {
	if sandboxID == "" {
		return types.Sandbox{}, errs.InvalidInput("sandbox.release", "release requires sandbox_id")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.Sandbox{}, err
	}
	defer end()

	scopeID := principal.TenantID
	if principal.SandboxID != "" {
		scopeID = principal.SandboxID
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID: scopeID,
		Key:     key,
		Action:  idemActionRelease,
		Request: struct {
			SandboxID        string    `json:"sandbox_id"`
			ExpectedDeadline time.Time `json:"expected_deadline"`
		}{sandboxID, expectedDeadline},
	}, func(guard *idemGuard) (types.Sandbox, error) {
		return s.releaseLocked(ctx, releaseParams{
			Principal:        principal,
			SandboxID:        sandboxID,
			ExpectedDeadline: expectedDeadline,
			Guard:            guard,
		})
	})
}

type releaseParams struct {
	Principal        auth.Principal
	SandboxID        string
	ExpectedDeadline time.Time
	Guard            *idemGuard
}

func (s *Service) releaseLocked(ctx context.Context, params releaseParams) (types.Sandbox, error) {
	principal, sandboxID, expectedDeadline, guard := params.Principal, params.SandboxID, params.ExpectedDeadline, params.Guard
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()
	unlockCfg := s.configLocks.Lock(sandboxID)
	defer unlockCfg()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if row.State == types.StateTerminated {
		return s.catalog.Get(ctx, principal, sandboxID)
	}
	if !expectedDeadline.IsZero() {
		current := settings.Deadline
		if row.State == types.StatePaused {
			current = settings.PausedUntil
		}
		if !current.Equal(expectedDeadline) {
			return types.Sandbox{}, errs.Fail(ErrConflict, "sandbox.release.deadline_changed", slog.String("sandbox", sandboxID))
		}
	}

	vm, err := s.loadVMForRelease(ctx, sandboxID, row.VmID)
	if err != nil {
		return types.Sandbox{}, err
	}

	guard.MarkMutated()
	if s.connections != nil {
		s.connections.CloseSandboxConnections(sandboxID)
	}
	if err := s.revokeEgress(sandboxID); err != nil {
		return types.Sandbox{}, err
	}

	if err := s.commitSandboxRelease(ctx, sandboxID, vm); err != nil {
		return types.Sandbox{}, err
	}

	if vm != nil {
		if err := s.cleanupVM(context.WithoutCancel(ctx), *vm); err != nil {
			slog.Warn("silo deferred released VM cleanup", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(err))
		}
	}

	return s.catalog.Get(ctx, principal, sandboxID)
}

func (s *Service) loadVMForRelease(ctx context.Context, sandboxID, vmID string) (*VMRecord, error) {
	if vmID == "" {
		return nil, nil
	}
	vmRow, err := dbgen.New(s.database).GetVM(ctx, vmID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	loaded, decErr := vmRecordFromRow(vmRow)
	if decErr != nil {
		slog.Warn("silo releasing sandbox with corrupted vm metadata", "sandbox", sandboxID, "vm", vmRow.ID, errs.LogAttr(decErr))
	}
	return &loaded, nil
}

func (s *Service) commitSandboxRelease(ctx context.Context, sandboxID string, vm *VMRecord) error {
	var retiredID string
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		current, err := q.GetSandbox(ctx, sandboxID)
		if err != nil {
			return err
		}
		if err := store.RequireOne(q.MarkSandboxTerminated(ctx, dbgen.MarkSandboxTerminatedParams{
			LastError: "",
			ID:        sandboxID,
		})); err != nil {
			return err
		}
		if vm != nil {
			if _, err := q.MarkVMDeleting(ctx, vm.ID); err != nil {
				return err
			}
		}
		if id := current.SuspendedSnapshotID.String; id != "" {
			retired, err := s.retireSnapshotIfUnusedInTx(ctx, tx, id, true)
			if err != nil {
				return err
			}
			if retired {
				retiredID = id
			}
		}
		return nil
	})
	if err == nil && retiredID != "" {
		s.cleanupRetired(ctx, retiredID)
	}
	return err
}
