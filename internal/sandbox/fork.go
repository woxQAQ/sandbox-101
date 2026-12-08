package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

const (
	maxForkBranches    = 32
	minForkConcurrency = 4
)

func defaultForkConcurrency(cpus int) int {
	return min(max(minForkConcurrency, cpus*2/3), maxForkBranches)
}

type forkBranch struct {
	sandboxID    string
	token        string
	vm           VMRecord
	settings     Settings
	directPolicy *hosttypes.NetworkPolicy
}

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
		Request:        canonicalForkCommand(effectiveCmd, count, settings),
	}, func(guard *idemGuard) (types.ForkDelivery, error) {
		var source forkSource
		if cmd.CheckpointID != "" {
			snap, manifest, releasePin, loadErr := s.loadAndPinPublishedSnapshot(ctx, principal, cmd.CheckpointID)
			if loadErr != nil {
				return types.ForkDelivery{}, loadErr
			}
			source = forkSource{
				Snapshot:   snap,
				Manifest:   manifest,
				ReleasePin: releasePin,
			}
		} else {
			var loadErr error
			source, loadErr = s.prepareForkSourceSandbox(ctx, principal, cmd.SandboxID, guard)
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

		branches := make([]forkBranch, 0, count)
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
				branches = append(branches, forkBranch{
					sandboxID: preTokens[i].id,
					token:     preTokens[i].token,
					vm:        vm,
					settings:  branchSettings,
				})
			}
			guard.MarkMutated()
			return nil
		}); err != nil {
			return types.ForkDelivery{}, err
		}

		rollbackBatch := func(cause error) (types.ForkDelivery, error) {
			s.rollbackForkBranches(branches, cause)
			return types.ForkDelivery{}, cause
		}

		if err := s.startForkBranches(ctx, principal.TenantID, branches, source); err != nil {
			return rollbackBatch(err)
		}
		if err := s.commitForkBranches(ctx, branches); err != nil {
			return rollbackBatch(err)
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

// startForkBranches clones and activates all reserved branches concurrently under
// the node-wide fork semaphore. On the first branch error, it cancels sibling
// branches immediately and waits for every in-flight worker to exit before
// returning so rollback never races an active launch or activation.
func (s *Service) startForkBranches(ctx context.Context, tenantID string, branches []forkBranch, source forkSource) error {
	g, gctx := errgroup.WithContext(ctx)
	for i := range branches {
		b := &branches[i]
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}
			select {
			case s.forkSem <- struct{}{}:
				defer func() {
					<-s.forkSem
				}()
			case <-gctx.Done():
				return gctx.Err()
			}
			if err := gctx.Err(); err != nil {
				return err
			}
			if err := s.startClonedVM(gctx, b.vm, source.Snapshot, source.Manifest); err != nil {
				return err
			}
			if err := gctx.Err(); err != nil {
				return err
			}
			directPolicy, err := s.activateVM(gctx, activationParams{
				VM:             b.vm,
				SandboxID:      b.sandboxID,
				TenantID:       tenantID,
				Settings:       b.settings,
				ActiveRevision: b.settings.ActiveRevision,
				ResetIdentity:  true,
			})
			if err != nil {
				return err
			}
			b.directPolicy = directPolicy
			return nil
		})
	}
	return g.Wait()
}

// commitForkBranches transitions every branch VM and sandbox to running in one
// atomic write transaction so partial batches never become externally visible.
func (s *Service) commitForkBranches(ctx context.Context, branches []forkBranch) error {
	now := time.Now().UTC()
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		for i := range branches {
			b := &branches[i]
			b.settings.Deadline = now.Add(time.Duration(b.settings.TTLSeconds) * time.Second)
			if err := updateVMRunningInTx(ctx, q, b.vm, b.settings.Policy.Mode, b.directPolicy); err != nil {
				return err
			}
			if err := store.RequireOne(q.UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
				VmID:     b.vm.ID,
				Settings: store.MarshalDoc(b.settings),
				ID:       b.sandboxID,
			})); err != nil {
				return err
			}
		}
		return nil
	})
}

// rollbackForkBranches revokes bindings, marks all branches terminated/deleting
// in one write transaction, and tears down branch VMs with bounded concurrency.
// Caller must wait for startForkBranches to finish before invoking rollback.
func (s *Service) rollbackForkBranches(branches []forkBranch, cause error) {
	bg := context.Background()
	lastErr := publicSandboxFailure(cause)
	for i := range branches {
		b := &branches[i]
		if s.connections != nil {
			s.connections.CloseSandboxConnections(b.sandboxID)
		}
		if revErr := s.activations.RevokeEgressBinding(b.sandboxID); revErr != nil {
			slog.Warn("silo failed to revoke egress during fork rollback", "sandbox", b.sandboxID, errs.LogAttr(revErr))
		}
	}
	if txErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		for i := range branches {
			b := &branches[i]
			if _, err := q.MarkSandboxTerminated(bg, dbgen.MarkSandboxTerminatedParams{
				LastError: lastErr,
				ID:        b.sandboxID,
			}); err != nil {
				return err
			}
			// Persist direct mode before marking deleting so deferred GC retries
			// still tear down any direct firewall policy installed during activation.
			if b.settings.Policy.Mode == types.PolicyModeDirect {
				if _, err := q.UpdateVMNetwork(bg, dbgen.UpdateVMNetworkParams{
					NetworkMode: types.PolicyModeDirect,
					ID:          b.vm.ID,
				}); err != nil {
					return err
				}
			}
			if _, err := q.MarkVMDeleting(bg, b.vm.ID); err != nil {
				return err
			}
		}
		return nil
	}); txErr != nil {
		slog.Warn("silo failed to mark fork branches terminated during rollback", errs.LogAttr(txErr))
	}

	limit := max(min(len(branches), cap(s.forkSem)), 1)
	cleanupSem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i := range branches {
		b := branches[i]
		vm := b.vm
		if b.settings.Policy.Mode == types.PolicyModeDirect {
			vm.NetworkMode = types.PolicyModeDirect
		}
		wg.Go(func() {
			cleanupSem <- struct{}{}
			defer func() {
				<-cleanupSem
			}()
			if cleanErr := s.cleanupVM(bg, vm); cleanErr != nil {
				slog.Warn("silo deferred failed fork branch VM cleanup", "sandbox", b.sandboxID, "vm", vm.ID, errs.LogAttr(cleanErr))
			}
		})
	}
	wg.Wait()
}

func (s *Service) prepareForkSourceSandbox(ctx context.Context, principal auth.Principal, sandboxID string, guard *idemGuard) (forkSource, error) {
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
			Guard:           guard,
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
