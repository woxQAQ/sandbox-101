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
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

const maxForkBranches = 32

// Fork clones 1-32 independent sandboxes from a running/paused sandbox or from
// a published checkpoint. When forking a running sandbox, one shared internal
// snapshot is captured and then cleaned up after all branches finish. On any
// failure, previously created branches in the batch are cleaned up cleanly.
func (s *Service) Fork(ctx context.Context, principal auth.Principal, key string, cmd types.Command) (types.ForkDelivery, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.ForkDelivery{}, errs.Fail(auth.ErrForbidden, "sandbox.fork")
	}
	end, err := s.beginMutation(false)
	if err != nil {
		return types.ForkDelivery{}, err
	}
	defer end()

	if (cmd.SandboxID == "") == (cmd.CheckpointID == "") {
		return types.ForkDelivery{}, errs.InvalidInput("sandbox.fork", "fork requires exactly one of sandbox_id or checkpoint_id")
	}
	count := cmd.Count
	if count == 0 {
		count = 1
	}
	if count < 1 || count > maxForkBranches {
		return types.ForkDelivery{}, errs.InvalidInput("sandbox.fork", "fork count must be between 1 and 32")
	}
	effectiveCmd := cmd
	if cmd.SandboxID != "" && effectiveCmd.Policy.Mode == "" {
		_, sourceSettings, err := s.loadAuthorizedSandbox(ctx, principal, cmd.SandboxID)
		if err != nil {
			return types.ForkDelivery{}, err
		}
		effectiveCmd.Policy = sourceSettings.Policy
	}
	settings, err := s.prepareSettings(principal, effectiveCmd)
	if err != nil {
		return types.ForkDelivery{}, err
	}

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         types.ActionFork,
		RejectDraining: true,
		Request:        cmd,
	}, func() (types.ForkDelivery, error) {
		var source forkSource
		if cmd.CheckpointID != "" {
			snap, manifest, loadErr := s.loadPublishedSnapshot(ctx, principal, cmd.CheckpointID)
			if loadErr != nil {
				return types.ForkDelivery{}, loadErr
			}
			source = forkSource{
				Snapshot:   snap,
				Manifest:   manifest,
				ReleasePin: s.pins.Acquire(snap.ID),
			}
		} else {
			var loadErr error
			source, loadErr = s.prepareForkSourceSandbox(ctx, principal, cmd.SandboxID)
			if loadErr != nil {
				return types.ForkDelivery{}, loadErr
			}
		}
		snap, manifest, ephemeral, sourcePinned := source.Snapshot, source.Manifest, source.Ephemeral, source.ReleasePin

		defer func() {
			if sourcePinned != nil {
				sourcePinned()
			}
			if ephemeral {
				bg := context.Background()
				if markErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
					_, err := dbgen.New(tx).MarkSnapshotDeleting(bg, snap.ID)
					return err
				}); markErr != nil {
					slog.Warn("silo failed to mark fork source snapshot deleting", "snapshot", snap.ID, errs.LogAttr(markErr))
				}
				if _, cleanErr := s.cleanupSnapshot(bg, snap); cleanErr != nil {
					slog.Warn("silo deferred fork source snapshot cleanup", "snapshot", snap.ID, errs.LogAttr(cleanErr))
				}
			}
		}()

		type branchEntry struct {
			sandboxID string
			token     string
			vm        VMRecord
			settings  Settings
		}

		branches := make([]branchEntry, 0, count)
		now := time.Now().UTC()
		perBranchHostBytes := runtimeHostBytes(manifest.Shape)

		// Pre-issue tokens outside the DB transaction.
		preTokens := make([]struct {
			id     string
			token  string
			digest string
		}, count)
		for i := range count {
			sbID := newID("sb-")
			tok, digest, tokErr := s.issueSandboxToken(sbID)
			if tokErr != nil {
				return types.ForkDelivery{}, tokErr
			}
			preTokens[i] = struct {
				id     string
				token  string
				digest string
			}{sbID, tok, digest}
		}

		// Reserve tenant quota, host capacity, sandbox rows, and VM rows atomically for the whole batch.
		if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
			if err := tenant.CheckBudget(ctx, tx, principal.TenantID, tenant.Usage{
				Slots:      int64(count),
				StorageMiB: int64(count) * manifest.Shape.DiskMiB,
			}); err != nil {
				return err
			}
			for i := range count {
				branchSettings := settings
				branchSettings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
				branchSettings.ActiveEpoch = s.epoch
				branchSettings.ActiveRevision = 1

				vm, allocErr := s.allocateVMInTx(ctx, tx, vmAllocParams{
					TenantID:          principal.TenantID,
					SandboxID:         preTokens[i].id,
					Purpose:           "sandbox",
					Generation:        1,
					ImageDigest:       manifest.Image,
					Shape:             manifest.Shape,
					BackingSnapshotID: snap.ID,
					MemoryDigest:      manifest.Files["ch/memory-ranges"],
					HostBytes:         perBranchHostBytes,
				})
				if allocErr != nil {
					return allocErr
				}
				if err := store.RequireOne(dbgen.New(tx).InsertSandbox(ctx, dbgen.InsertSandboxParams{
					ID:              preTokens[i].id,
					TenantID:        principal.TenantID,
					State:           types.StateProvisioning,
					VmID:            vm.ID,
					SnapshotID:      "",
					ImageDigest:     manifest.Image,
					Vcpus:           int64(manifest.Shape.VCPUs),
					MemoryMib:       manifest.Shape.MemoryMiB,
					DiskMib:         manifest.Shape.DiskMiB,
					ProvisionSource: "fork",
					CreationEpoch:   s.epoch,
					TokenDigest:     preTokens[i].digest,
					Settings:        store.MarshalDoc(branchSettings),
					ConfigRevision:  1,
					Fenced:          0,
					LastError:       "",
					CreatedAt:       now.Format(time.RFC3339Nano),
				})); err != nil {
					return err
				}
				branches = append(branches, branchEntry{
					sandboxID: preTokens[i].id,
					token:     preTokens[i].token,
					vm:        vm,
					settings:  branchSettings,
				})
			}
			return nil
		}); err != nil {
			return types.ForkDelivery{}, err
		}

		rollbackBatch := func(cause error) (types.ForkDelivery, error) {
			bg := context.Background()
			lastErr := publicSandboxFailure(cause)
			for _, b := range branches {
				if s.connections != nil {
					s.connections.CloseSandboxConnections(b.sandboxID)
				}
				if revErr := s.activations.RevokeEgressBinding(b.sandboxID); revErr != nil {
					slog.Warn("silo failed to revoke egress during fork rollback", "sandbox", b.sandboxID, errs.LogAttr(revErr))
				}
				if txErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
					q := dbgen.New(tx)
					if _, err := q.MarkSandboxTerminated(bg, dbgen.MarkSandboxTerminatedParams{
						LastError: lastErr,
						ID:        b.sandboxID,
					}); err != nil {
						return err
					}
					_, err := q.MarkVMDeleting(bg, b.vm.ID)
					return err
				}); txErr != nil {
					slog.Warn("silo failed to mark fork branch terminated during rollback", "sandbox", b.sandboxID, "vm", b.vm.ID, errs.LogAttr(txErr))
				}
				if cleanErr := s.cleanupVM(bg, b.vm); cleanErr != nil {
					slog.Warn("silo deferred failed fork branch VM cleanup", "sandbox", b.sandboxID, "vm", b.vm.ID, errs.LogAttr(cleanErr))
				}
			}
			return types.ForkDelivery{}, cause
		}

		for i := range branches {
			b := &branches[i]
			if err := s.startClonedVM(ctx, b.vm, snap, manifest); err != nil {
				return rollbackBatch(err)
			}
			directPolicy, err := s.activateVM(ctx, activationParams{
				VM:             b.vm,
				SandboxID:      b.sandboxID,
				TenantID:       principal.TenantID,
				Settings:       b.settings,
				ActiveRevision: b.settings.ActiveRevision,
				ResetIdentity:  true,
			})
			if err != nil {
				return rollbackBatch(err)
			}
			if err := s.persistVMRunning(ctx, b.vm, b.settings.Policy.Mode, directPolicy); err != nil {
				return rollbackBatch(err)
			}
			b.settings.Deadline = time.Now().UTC().Add(time.Duration(b.settings.TTLSeconds) * time.Second)
			if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
				return store.RequireOne(dbgen.New(tx).UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
					VmID:     b.vm.ID,
					Settings: store.MarshalDoc(b.settings),
					ID:       b.sandboxID,
				}))
			}); err != nil {
				return rollbackBatch(err)
			}
		}

		out := types.ForkDelivery{
			Sandboxes: make([]types.Sandbox, 0, len(branches)),
			Tokens:    make(map[string]string, len(branches)),
		}
		for _, b := range branches {
			view, err := s.catalog.Get(ctx, principal, b.sandboxID)
			if err != nil {
				return rollbackBatch(err)
			}
			out.Sandboxes = append(out.Sandboxes, view)
			out.Tokens[b.sandboxID] = b.token
		}
		return out, nil
	})
}

type forkSource struct {
	Snapshot   dbgen.Snapshot
	Manifest   SnapshotManifest
	Ephemeral  bool
	ReleasePin func()
}

func (s *Service) prepareForkSourceSandbox(ctx context.Context, principal auth.Principal, sandboxID string) (forkSource, error) {
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()

	row, _, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return forkSource{}, err
	}
	if row.Fenced != 0 {
		return forkSource{}, errs.Fail(ErrConflict, "sandbox.fork.source_fenced", slog.String("sandbox", sandboxID))
	}
	switch row.State {
	case types.StateRunning:
		vm, err := s.loadVM(ctx, row.VmID)
		if err != nil {
			return forkSource{}, err
		}
		captured, err := s.captureVM(ctx, captureParams{
			VM:              vm,
			TenantID:        row.TenantID,
			SourceSandboxID: sandboxID,
			Published:       false,
			CheckQuota:      false,
			ResumeAfter:     true,
		})
		if err != nil {
			return forkSource{}, err
		}
		return forkSource{
			Snapshot:   captured.Snapshot,
			Manifest:   captured.Manifest,
			Ephemeral:  true,
			ReleasePin: captured.ReleasePin,
		}, nil

	case types.StatePaused:
		if row.SnapshotID == "" {
			return forkSource{}, errs.Fail(ErrConflict, "sandbox.fork.missing_sleep_snapshot", slog.String("sandbox", sandboxID))
		}
		snap, err := dbgen.New(s.database).GetSnapshot(ctx, row.SnapshotID)
		if errors.Is(err, sql.ErrNoRows) {
			return forkSource{}, errs.Fail(ErrNotFound, "sandbox.fork.sleep_snapshot_not_found",
				slog.String("sandbox", sandboxID),
				slog.String("snapshot", row.SnapshotID),
			)
		}
		if err != nil {
			return forkSource{}, err
		}
		manifest, err := decodeSnapshotManifest(snap.Manifest)
		if err != nil {
			return forkSource{}, err
		}
		return forkSource{
			Snapshot:   snap,
			Manifest:   manifest,
			Ephemeral:  false,
			ReleasePin: s.pins.Acquire(snap.ID),
		}, nil

	default:
		return forkSource{}, errs.Fail(ErrConflict, "sandbox.fork.invalid_state",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
}
