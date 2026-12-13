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

// forkSourceRef names exactly one fork source kind and ID.
type forkSourceRef struct {
	sandboxID    string
	templateID   string
	checkpointID string
}

// forkFingerprint is the idempotency request shape for batch forks: the source
// identity plus the canonical fork request.
type forkFingerprint struct {
	SandboxID    string            `json:"sandbox_id,omitempty"`
	TemplateID   string            `json:"template_id,omitempty"`
	CheckpointID string            `json:"checkpoint_id,omitempty"`
	Request      types.ForkRequest `json:"request"`
}

type forkExecPlan struct {
	principal auth.Principal
	source    forkSourceRef
	request   types.ForkRequest
	count     int
	guard     *idemGuard
}

type preIssuedToken struct {
	id     string
	token  string
	digest string
}

type forkReserveParams struct {
	tenantID string
	count    int
	settings Settings
	source   forkSource
	guard    *idemGuard
}

// Fork clones 1-32 independent sandboxes from a running or paused sandbox. When
// forking a running sandbox, one shared internal snapshot is captured and then
// cleaned up after all branches finish. On any failure, previously created
// branches in the batch are cleaned up cleanly.
func (s *Service) Fork(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	req types.ForkRequest,
) (types.ForkDelivery, error) {
	return s.forkFrom(ctx, principal, key, forkSourceRef{
		sandboxID: sandboxID,
	}, req)
}

// ForkCheckpoint clones 1-32 independent sandboxes from a checkpoint.
func (s *Service) ForkCheckpoint(
	ctx context.Context,
	principal auth.Principal,
	key, checkpointID string,
	req types.ForkRequest,
) (types.ForkDelivery, error) {
	return s.forkFrom(ctx, principal, key, forkSourceRef{
		checkpointID: checkpointID,
	}, req)
}

// ForkTemplate clones 1-32 independent sandboxes from a tenant template.
func (s *Service) ForkTemplate(
	ctx context.Context,
	principal auth.Principal,
	key, templateID string,
	req types.ForkRequest,
) (types.ForkDelivery, error) {
	return s.forkFrom(ctx, principal, key, forkSourceRef{
		templateID: templateID,
	}, req)
}

func (s *Service) forkFrom(
	ctx context.Context,
	principal auth.Principal,
	key string,
	ref forkSourceRef,
	req types.ForkRequest,
) (types.ForkDelivery, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.ForkDelivery{}, errs.Fail(auth.ErrForbidden, "sandbox.fork")
	}
	count := normalizeForkCount(req.Count)
	if count == 0 {
		return types.ForkDelivery{}, errs.InvalidInput("sandbox.fork", "fork count must be between 1 and 32")
	}
	if ref.sandboxID == "" && ref.templateID == "" && ref.checkpointID == "" {
		return types.ForkDelivery{}, errs.InvalidInput("sandbox.fork", "fork requires exactly one source")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.ForkDelivery{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         idemActionFork,
		RejectDraining: true,
		Request: forkFingerprint{
			SandboxID:    ref.sandboxID,
			TemplateID:   ref.templateID,
			CheckpointID: ref.checkpointID,
			Request:      canonicalForkRequest(req, count),
		},
	}, func(guard *idemGuard) (types.ForkDelivery, error) {
		return s.executeFork(ctx, forkExecPlan{
			principal: principal,
			source:    ref,
			request:   req,
			count:     count,
			guard:     guard,
		})
	})
}

// normalizeForkCount maps the implicit zero count to one and reports 0 when the
// explicit count is outside the supported 1-32 branch range.
func normalizeForkCount(count int) int {
	switch {
	case count == 0:
		return 1
	case count < 1 || count > maxForkBranches:
		return 0
	default:
		return count
	}
}

func (s *Service) executeFork(ctx context.Context, plan forkExecPlan) (types.ForkDelivery, error) {
	settings, err := s.resolveForkSettings(ctx, plan.principal, plan.source, plan.request)
	if err != nil {
		return types.ForkDelivery{}, err
	}
	source, err := s.loadForkSource(ctx, plan.principal, plan.source, plan.guard)
	if err != nil {
		return types.ForkDelivery{}, err
	}
	defer s.releaseForkSource(source)

	branches, err := s.reserveForkBranches(ctx, forkReserveParams{
		tenantID: plan.principal.TenantID,
		count:    plan.count,
		settings: settings,
		source:   source,
		guard:    plan.guard,
	})
	if err != nil {
		return types.ForkDelivery{}, err
	}

	rollbackBatch := func(cause error) (types.ForkDelivery, error) {
		s.rollbackForkBranches(branches, cause)
		return types.ForkDelivery{}, cause
	}
	if err := s.startForkBranches(ctx, plan.principal.TenantID, branches, source); err != nil {
		return rollbackBatch(err)
	}
	if err := s.commitForkBranches(ctx, branches); err != nil {
		return rollbackBatch(err)
	}
	out, err := s.buildForkDelivery(ctx, plan.principal, branches)
	if err != nil {
		return rollbackBatch(err)
	}
	return out, nil
}

func (s *Service) resolveForkSettings(
	ctx context.Context,
	principal auth.Principal,
	ref forkSourceRef,
	req types.ForkRequest,
) (Settings, error) {
	input := settingsInput{
		Env:                req.Env,
		Policy:             req.Policy,
		CredentialsVersion: req.CredentialsVersion,
		TTLSeconds:         req.TTLSeconds,
		OnExpire:           req.OnExpire,
		AutoRenew:          req.AutoRenew,
	}
	if ref.sandboxID != "" && input.Policy.Mode == "" {
		_, sourceSettings, err := s.loadAuthorizedSandbox(ctx, principal, ref.sandboxID)
		if err != nil {
			return Settings{}, err
		}
		input.Policy = sourceSettings.Policy
	}
	return s.prepareSettings(principal, input)
}

// loadForkSource pins the immutable snapshot a batch will clone from: a
// template or checkpoint directly, or a temporary capture of a sandbox.
func (s *Service) loadForkSource(
	ctx context.Context,
	principal auth.Principal,
	ref forkSourceRef,
	guard *idemGuard,
) (forkSource, error) {
	var resource resourceRef
	switch {
	case ref.checkpointID != "":
		resource = resourceRef{
			kind: checkpointKind,
			id:   ref.checkpointID,
		}
	case ref.templateID != "":
		resource = resourceRef{
			kind: templateKind,
			id:   ref.templateID,
		}
	default:
		return s.prepareForkSourceSandbox(ctx, principal, ref.sandboxID, guard)
	}
	snap, manifest, releasePin, err := s.loadAndPinResource(ctx, principal, resource)
	if err != nil {
		return forkSource{}, err
	}
	return forkSource{
		resource:   resource,
		Snapshot:   snap,
		Manifest:   manifest,
		ReleasePin: releasePin,
	}, nil
}

func (s *Service) releaseForkSource(source forkSource) {
	if source.ReleasePin != nil {
		source.ReleasePin()
	}
	if !source.Ephemeral {
		return
	}
	bg := context.Background()
	snap := source.Snapshot
	var retired bool
	if markErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		var err error
		retired, err = s.retireSnapshotIfUnusedInTx(bg, tx, snap.ID, true)
		return err
	}); markErr != nil {
		slog.Warn("silo failed to mark fork source snapshot deleting", "snapshot", snap.ID, errs.LogAttr(markErr))
		return
	}
	if retired {
		s.cleanupRetired(bg, snap.ID)
	}
}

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

func (source forkSource) recheck(ctx context.Context, tx *sql.Tx, tenantID string) error {
	if source.resource.id != "" {
		return source.resource.recheck(ctx, tx, tenantID, source.Snapshot)
	}
	var current dbgen.Snapshot
	var err error
	if source.Ephemeral {
		current, err = dbgen.New(tx).GetSnapshot(ctx, source.Snapshot.ID)
	} else {
		current, err = suspendedSnapshot(ctx, tx, source.sandbox)
	}
	if err != nil {
		return err
	}
	if current.TenantID != tenantID || current.State != "ready" || current.ManifestSha256 != source.Snapshot.ManifestSha256 {
		return ErrConflict
	}
	return validateSnapshotManifest(current, source.Manifest)
}

type forkSource struct {
	resource   resourceRef
	sandbox    dbgen.Sandbox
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
			SkipContentHash: true,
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
		snap, manifest, release, err := s.pinSource(ctx, func(tx *sql.Tx) (dbgen.Snapshot, error) {
			return suspendedSnapshot(ctx, tx, row)
		})
		if err != nil {
			return forkSource{}, err
		}
		return forkSource{
			Snapshot:   snap,
			Manifest:   manifest,
			sandbox:    row,
			ReleasePin: release,
		}, nil

	default:
		return forkSource{}, errs.Fail(ErrConflict, "sandbox.fork.invalid_state",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
}
