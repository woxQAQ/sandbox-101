package sandbox

import (
	"context"
	"database/sql"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

func (s *Service) issueForkTokens(count int) ([]preIssuedToken, error) {
	preTokens := make([]preIssuedToken, count)
	for i := range count {
		sbID := newID("sb-")
		tok, digest, err := s.issueSandboxToken(sbID)
		if err != nil {
			return nil, err
		}
		preTokens[i] = preIssuedToken{
			id:     sbID,
			token:  tok,
			digest: digest,
		}
	}
	return preTokens, nil
}

// reserveForkBranches pre-issues branch tokens and atomically reserves tenant
// quota, host capacity, sandbox rows, and VM rows for the whole batch.
func (s *Service) reserveForkBranches(ctx context.Context, params forkReserveParams) ([]forkBranch, error) {
	preTokens, err := s.issueForkTokens(params.count)
	if err != nil {
		return nil, err
	}

	branches := make([]forkBranch, 0, params.count)
	now := time.Now().UTC()
	manifest := params.source.Manifest
	perBranchHostBytes := runtimeHostBytes(manifest.Shape)

	err = store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if err := params.source.recheck(ctx, tx, params.tenantID); err != nil {
			return err
		}
		if err := tenant.CheckBudget(ctx, tx, params.tenantID, tenant.Usage{
			Slots:      int64(params.count),
			StorageMiB: int64(params.count) * manifest.Shape.DiskMiB,
		}); err != nil {
			return err
		}
		for i := range params.count {
			branchSettings := params.settings
			branchSettings.Deadline = now.Add(time.Duration(params.settings.TTLSeconds) * time.Second)
			branchSettings.ActiveEpoch = s.epoch
			branchSettings.ActiveRevision = 1

			vm, allocErr := s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:          params.tenantID,
				SandboxID:         preTokens[i].id,
				Purpose:           "sandbox",
				ImageDigest:       manifest.Image,
				Shape:             manifest.Shape,
				BackingSnapshotID: params.source.Snapshot.ID,
				HostBytes:         perBranchHostBytes,
			})
			if allocErr != nil {
				return allocErr
			}
			if err := store.RequireOne(dbgen.New(tx).InsertSandbox(ctx, dbgen.InsertSandboxParams{
				ID:              preTokens[i].id,
				TenantID:        params.tenantID,
				State:           types.StateProvisioning,
				VmID:            vm.ID,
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
		params.guard.MarkMutated()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return branches, nil
}

func (s *Service) buildForkDelivery(ctx context.Context, principal auth.Principal, branches []forkBranch) (types.ForkDelivery, error) {
	out := types.ForkDelivery{
		Sandboxes: make([]types.Sandbox, 0, len(branches)),
		Tokens:    make(map[string]string, len(branches)),
	}
	for _, b := range branches {
		view, err := s.catalog.Get(ctx, principal, b.sandboxID)
		if err != nil {
			return types.ForkDelivery{}, err
		}
		out.Sandboxes = append(out.Sandboxes, view)
		out.Tokens[b.sandboxID] = b.token
	}
	return out, nil
}

// startForkBranches enforces a two-stage batch barrier under the node-wide fork
// semaphore: Stage 1 boots and runs prepareActivation on all N branches while
// keeping workloads frozen; Stage 2 runs releaseWorkload only after every branch
// passes Stage 1. Any Stage 1 error cancels siblings and waits for all workers
// to exit so rollback tears down still-frozen branches with zero execution.
func (s *Service) startForkBranches(ctx context.Context, tenantID string, branches []forkBranch, source forkSource) error {
	if err := s.prepareForkBranches(ctx, tenantID, branches, source); err != nil {
		return err
	}
	return s.releaseForkBranches(ctx, branches)
}

func (s *Service) prepareForkBranches(ctx context.Context, tenantID string, branches []forkBranch, source forkSource) error {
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
			prepared, err := s.prepareActivation(gctx, activationParams{
				VM:             b.vm,
				SandboxID:      b.sandboxID,
				TenantID:       tenantID,
				Settings:       b.settings,
				ActiveRevision: b.settings.ActiveRevision,
				ResetIdentity:  true,
				ExpectFrozen:   true,
			})
			if err != nil {
				return err
			}
			b.prepared = prepared
			b.directPolicy = prepared.DirectPolicy
			return nil
		})
	}
	return g.Wait()
}

func (s *Service) releaseForkBranches(ctx context.Context, branches []forkBranch) error {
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
			return s.releaseWorkload(gctx, b.prepared)
		})
	}
	return g.Wait()
}

// commitForkBranches transitions every branch VM and sandbox to running in one
// atomic write transaction so partial batches never become externally visible.
func (s *Service) commitForkBranches(ctx context.Context, branches []forkBranch) error {
	if err := s.fault("fork.commit"); err != nil {
		return err
	}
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
		if revErr := s.revokeEgress(b.sandboxID); revErr != nil {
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
