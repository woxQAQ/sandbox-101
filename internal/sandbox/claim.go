package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// Claim synchronously provisions a sandbox from exactly one source: an OCI
// image, a tenant template, or a published checkpoint. Image claims degrade
// through warm pool, golden clone, then cold boot; templates and checkpoints
// never fall back to a cold boot.
func (s *Service) Claim(
	ctx context.Context,
	principal auth.Principal,
	key string,
	req types.ClaimSandboxRequest,
) (types.SandboxDelivery, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.SandboxDelivery{}, errs.Fail(auth.ErrForbidden, "sandbox.claim")
	}
	if err := validateClaimSource(req); err != nil {
		return types.SandboxDelivery{}, err
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         idemActionClaim,
		RejectDraining: true,
		Request:        canonicalClaimRequest(req),
	}, func(guard *idemGuard) (types.SandboxDelivery, error) {
		settings, err := s.prepareSettings(principal, settingsInput{
			Env:                req.Env,
			Policy:             req.Policy,
			CredentialsVersion: req.CredentialsVersion,
			TTLSeconds:         req.TTLSeconds,
			OnExpire:           req.OnExpire,
			AutoRenew:          req.AutoRenew,
		})
		if err != nil {
			return types.SandboxDelivery{}, err
		}
		params := claimParams{
			Principal: principal,
			Request:   req,
			Settings:  settings,
			Guard:     guard,
		}
		switch {
		case req.TemplateID != "":
			return s.claimFromTemplate(ctx, params)
		case req.CheckpointID != "":
			return s.claimFromCheckpoint(ctx, params)
		default:
			return s.claimFromImage(ctx, params)
		}
	})
}

// validateClaimSource enforces that the request names exactly one source and
// that an image claim always states its shape.
func validateClaimSource(req types.ClaimSandboxRequest) error {
	sources := 0
	for _, named := range []bool{req.Image != "", req.TemplateID != "", req.CheckpointID != ""} {
		if named {
			sources++
		}
	}
	if sources != 1 {
		return errs.InvalidInput("sandbox.claim", "claim requires exactly one of image, template_id, or checkpoint_id")
	}
	if req.Image != "" && req.Shape == nil {
		return errs.InvalidInput("sandbox.claim", "image claim requires shape")
	}
	return nil
}

type claimParams struct {
	Principal auth.Principal
	Request   types.ClaimSandboxRequest
	Settings  Settings
	Guard     *idemGuard
}

type claimFinalizeParams struct {
	principal     auth.Principal
	sandboxID     string
	token         string
	vm            VMRecord
	settings      Settings
	resetIdentity bool
}

// claimSandboxRow is the durable reservation written for every claim source.
type claimSandboxRow struct {
	sandboxID       string
	tenantID        string
	vmID            string
	imageDigest     string
	shape           types.Shape
	provisionSource string
	tokenDigest     string
	settings        Settings
	createdAt       time.Time
}

type imageClaimParams struct {
	row      claimSandboxRow
	guard    *idemGuard
	goldenID string
	poolKey  string
}

type snapshotClaimParams struct {
	row        claimSandboxRow
	guard      *idemGuard
	snapshotID string
	allowWarm  bool
}

// claimFromImage degrades through three tiers: an already running (image,
// shape) warm VM, a COW clone of the durable system golden, then a cold boot.
func (s *Service) claimFromImage(ctx context.Context, params claimParams) (types.SandboxDelivery, error) {
	principal, req, settings, guard := params.Principal, params.Request, params.Settings, params.Guard
	shape := *req.Shape
	if err := validateShape(shape); err != nil {
		return types.SandboxDelivery{}, err
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.dataDir, req.Image); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return types.SandboxDelivery{}, errs.Mark(err, ErrNotFound, "sandbox.claim_image.load_image", slog.String("image", req.Image))
		}
		return types.SandboxDelivery{}, errs.Mark(err, ErrIncompatible, "sandbox.claim_image.load_image", slog.String("image", req.Image))
	}

	golden, manifest, releaseGolden := s.loadCloneGolden(ctx, req.Image, shape)
	defer releaseGolden()

	sbID := newID("sb-")
	token, tokenDigest, err := s.issueSandboxToken(sbID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	now := time.Now().UTC()
	settings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
	settings.ActiveEpoch = s.epoch
	settings.ActiveRevision = 1

	vm, source, err := s.reserveImageClaim(ctx, imageClaimParams{
		row: claimSandboxRow{
			sandboxID:   sbID,
			tenantID:    principal.TenantID,
			imageDigest: req.Image,
			shape:       shape,
			tokenDigest: tokenDigest,
			settings:    settings,
			createdAt:   now,
		},
		guard:    guard,
		poolKey:  snapshot.PoolKey(req.Image, shape),
		goldenID: golden.ID,
	})
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	finish := func(resetIdentity bool) (types.SandboxDelivery, error) {
		return s.finalizeClaimedSandbox(ctx, claimFinalizeParams{
			principal:     principal,
			sandboxID:     sbID,
			token:         token,
			vm:            vm,
			settings:      settings,
			resetIdentity: resetIdentity,
		})
	}
	switch source {
	case types.ProvisionWarm:
		return finish(true)
	case types.ProvisionClone:
		// The golden pin stays held across startClonedVM so GC cannot drop files.
		if err := s.startClonedVM(ctx, vm, golden, manifest); err != nil {
			s.rollbackFailedClaim(sbID, vm, err)
			return types.SandboxDelivery{}, err
		}
		return finish(true)
	default:
		if err := s.startColdVM(ctx, vm); err != nil {
			s.rollbackFailedClaim(sbID, vm, err)
			return types.SandboxDelivery{}, err
		}
		return finish(false)
	}
}

// claimFromTemplate provisions from a tenant template warm VM or template clone.
// A template may carry arbitrary warmup state, so there is no cold fallback.
func (s *Service) claimFromTemplate(ctx context.Context, params claimParams) (types.SandboxDelivery, error) {
	principal, req, settings, guard := params.Principal, params.Request, params.Settings, params.Guard
	tpl, manifest, releasePin, err := s.loadAndPinPublishedSnapshot(ctx, principal, req.TemplateID, snapshot.KindNameTemplate)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer releasePin()
	shape, err := claimShape(req.Shape, manifest.Shape)
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	sbID := newID("sb-")
	token, tokenDigest, err := s.issueSandboxToken(sbID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	now := time.Now().UTC()
	settings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
	settings.ActiveEpoch = s.epoch
	settings.ActiveRevision = 1

	vm, fromWarm, err := s.reserveSnapshotClaim(ctx, snapshotClaimParams{
		row: claimSandboxRow{
			sandboxID:   sbID,
			tenantID:    principal.TenantID,
			imageDigest: manifest.Image,
			shape:       shape,
			tokenDigest: tokenDigest,
			settings:    settings,
			createdAt:   now,
		},
		guard:      guard,
		snapshotID: tpl.ID,
		allowWarm:  true,
	})
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	if !fromWarm {
		if err := s.startClonedVM(ctx, vm, tpl, manifest); err != nil {
			s.rollbackFailedClaim(sbID, vm, err)
			return types.SandboxDelivery{}, err
		}
	}
	return s.finalizeClaimedSandbox(ctx, claimFinalizeParams{
		principal:     principal,
		sandboxID:     sbID,
		token:         token,
		vm:            vm,
		settings:      settings,
		resetIdentity: true,
	})
}

// claimFromCheckpoint provisions a state-specific clone of a published
// checkpoint. Checkpoints never enter or draw from the warm pool.
func (s *Service) claimFromCheckpoint(ctx context.Context, params claimParams) (types.SandboxDelivery, error) {
	principal, req, settings, guard := params.Principal, params.Request, params.Settings, params.Guard
	ckpt, manifest, releasePin, err := s.loadAndPinPublishedSnapshot(ctx, principal, req.CheckpointID, snapshot.KindNameCheckpoint)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer releasePin()
	shape, err := claimShape(req.Shape, manifest.Shape)
	if err != nil {
		return types.SandboxDelivery{}, err
	}

	sbID := newID("sb-")
	token, tokenDigest, err := s.issueSandboxToken(sbID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	now := time.Now().UTC()
	settings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
	settings.ActiveEpoch = s.epoch
	settings.ActiveRevision = 1

	vm, _, err := s.reserveSnapshotClaim(ctx, snapshotClaimParams{
		row: claimSandboxRow{
			sandboxID:   sbID,
			tenantID:    principal.TenantID,
			imageDigest: manifest.Image,
			shape:       shape,
			tokenDigest: tokenDigest,
			settings:    settings,
			createdAt:   now,
		},
		guard:      guard,
		snapshotID: ckpt.ID,
		allowWarm:  false,
	})
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	if err := s.startClonedVM(ctx, vm, ckpt, manifest); err != nil {
		s.rollbackFailedClaim(sbID, vm, err)
		return types.SandboxDelivery{}, err
	}
	return s.finalizeClaimedSandbox(ctx, claimFinalizeParams{
		principal:     principal,
		sandboxID:     sbID,
		token:         token,
		vm:            vm,
		settings:      settings,
		resetIdentity: true,
	})
}

// claimShape resolves the durable shape for a snapshot claim: an omitted shape
// takes the snapshot's shape, while an explicit shape must match exactly.
func claimShape(requested *types.Shape, snapshotShape types.Shape) (types.Shape, error) {
	if requested == nil {
		return snapshotShape, nil
	}
	if *requested != snapshotShape {
		return types.Shape{}, errs.InvalidInput("sandbox.claim_snapshot", "snapshot claim cannot override snapshot shape")
	}
	return snapshotShape, nil
}

// loadCloneGolden probes and pins the ready system golden for (image, shape) and
// verifies its manifest against the current host compatibility. Unusable
// goldens degrade the caller to a cold boot instead of blocking delivery.
func (s *Service) loadCloneGolden(
	ctx context.Context,
	imageDigest string,
	shape types.Shape,
) (dbgen.Snapshot, SnapshotManifest, func()) {
	noop := func() {}
	poolKey := snapshot.PoolKey(imageDigest, shape)
	row, err := dbgen.New(s.database).GetReadyPoolGolden(ctx, poolKey)
	if errors.Is(err, sql.ErrNoRows) {
		return dbgen.Snapshot{}, SnapshotManifest{}, noop
	}
	if err != nil {
		slog.Warn("silo skipped pool golden probe", "pool_key", poolKey, errs.LogAttr(err))
		return dbgen.Snapshot{}, SnapshotManifest{}, noop
	}
	release := s.snapshots.Pin(row.ID)
	reason := ""
	manifest, err := s.snapshots.LoadManifest(row.ID, row.ManifestSha256)
	switch {
	case err != nil:
		reason = "manifest unavailable: " + err.Error()
	case manifest.Compatibility != s.backend.Compatibility():
		reason = "host compatibility mismatch"
	case manifest.Shape != shape:
		reason = "shape mismatch"
	case manifest.Image != imageDigest:
		reason = "image mismatch"
	}
	if reason != "" {
		slog.Warn("silo ignoring unusable pool golden snapshot", "snapshot", row.ID, "pool_key", poolKey, "reason", reason)
		release()
		return dbgen.Snapshot{}, SnapshotManifest{}, noop
	}
	return row, manifest, release
}

// reserveImageClaim performs the atomic warm/clone/cold reservation in one write
// transaction and reports which tier the sandbox received.
func (s *Service) reserveImageClaim(ctx context.Context, params imageClaimParams) (VMRecord, string, error) {
	var (
		vm     VMRecord
		source = types.ProvisionCold
	)
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if err := tenant.CheckBudget(ctx, tx, params.row.tenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: params.row.shape.DiskMiB,
		}); err != nil {
			return err
		}
		warmVM, claimed, err := s.tryClaimWarmVMByImageInTx(ctx, tx, warmImageClaimParams{
			TenantID:    params.row.tenantID,
			ImageDigest: params.row.imageDigest,
			Shape:       params.row.shape,
			SandboxID:   params.row.sandboxID,
		})
		if err != nil {
			return err
		}
		switch {
		case claimed:
			vm, source = warmVM, types.ProvisionWarm
		case params.goldenID != "" && s.poolGoldenReadyInTx(ctx, tx, params):
			allocated, err := s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:          params.row.tenantID,
				SandboxID:         params.row.sandboxID,
				Purpose:           "sandbox",
				ImageDigest:       params.row.imageDigest,
				Shape:             params.row.shape,
				BackingSnapshotID: params.goldenID,
				HostBytes:         runtimeHostBytes(params.row.shape),
			})
			if err != nil {
				return err
			}
			vm, source = allocated, types.ProvisionClone
		default:
			allocated, err := s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:    params.row.tenantID,
				SandboxID:   params.row.sandboxID,
				Purpose:     "sandbox",
				ImageDigest: params.row.imageDigest,
				Shape:       params.row.shape,
				HostBytes:   runtimeHostBytes(params.row.shape),
			})
			if err != nil {
				return err
			}
			vm, source = allocated, types.ProvisionCold
		}
		params.row.vmID = vm.ID
		params.row.provisionSource = source
		if err := s.insertClaimSandboxInTx(ctx, tx, params.row); err != nil {
			return err
		}
		params.guard.MarkMutated()
		return nil
	})
	return vm, source, err
}

// poolGoldenReadyInTx re-verifies the pinned golden inside the reservation
// transaction so an admin delete that landed before the pin cannot be cloned.
func (s *Service) poolGoldenReadyInTx(ctx context.Context, tx *sql.Tx, params imageClaimParams) bool {
	row, err := dbgen.New(tx).GetSnapshot(ctx, params.goldenID)
	if err != nil {
		return false
	}
	return row.Kind == snapshot.KindNameGolden && row.State == "ready" && row.PoolKey == params.poolKey
}

// reserveSnapshotClaim performs the atomic warm/clone reservation for template
// and checkpoint claims.
func (s *Service) reserveSnapshotClaim(ctx context.Context, params snapshotClaimParams) (VMRecord, bool, error) {
	var (
		vm       VMRecord
		fromWarm bool
	)
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if err := tenant.CheckBudget(ctx, tx, params.row.tenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: params.row.shape.DiskMiB,
		}); err != nil {
			return err
		}
		if params.allowWarm {
			warmVM, claimed, err := s.tryClaimWarmVMInTx(ctx, tx, warmClaimParams{
				TenantID:   params.row.tenantID,
				Shape:      params.row.shape,
				SnapshotID: params.snapshotID,
				SandboxID:  params.row.sandboxID,
			})
			if err != nil {
				return err
			}
			if claimed {
				vm, fromWarm = warmVM, true
			}
		}
		if !fromWarm {
			allocated, err := s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:          params.row.tenantID,
				SandboxID:         params.row.sandboxID,
				Purpose:           "sandbox",
				ImageDigest:       params.row.imageDigest,
				Shape:             params.row.shape,
				BackingSnapshotID: params.snapshotID,
				HostBytes:         runtimeHostBytes(params.row.shape),
			})
			if err != nil {
				return err
			}
			vm = allocated
		}
		params.row.vmID = vm.ID
		params.row.provisionSource = types.ProvisionWarm
		if !fromWarm {
			params.row.provisionSource = types.ProvisionClone
		}
		if err := s.insertClaimSandboxInTx(ctx, tx, params.row); err != nil {
			return err
		}
		params.guard.MarkMutated()
		return nil
	})
	return vm, fromWarm, err
}

func (s *Service) insertClaimSandboxInTx(ctx context.Context, tx *sql.Tx, row claimSandboxRow) error {
	return store.RequireOne(dbgen.New(tx).InsertSandbox(ctx, dbgen.InsertSandboxParams{
		ID:              row.sandboxID,
		TenantID:        row.tenantID,
		State:           types.StateProvisioning,
		VmID:            row.vmID,
		SnapshotID:      "",
		ImageDigest:     row.imageDigest,
		Vcpus:           int64(row.shape.VCPUs),
		MemoryMib:       row.shape.MemoryMiB,
		DiskMib:         row.shape.DiskMiB,
		ProvisionSource: row.provisionSource,
		CreationEpoch:   s.epoch,
		TokenDigest:     row.tokenDigest,
		Settings:        store.MarshalDoc(row.settings),
		ConfigRevision:  1,
		Fenced:          0,
		LastError:       "",
		CreatedAt:       row.createdAt.Format(time.RFC3339Nano),
	}))
}

func (s *Service) rollbackFailedClaim(sandboxID string, vm VMRecord, cause error) {
	bg := context.Background()
	if revErr := s.revokeEgress(sandboxID); revErr != nil {
		slog.Warn("silo failed to revoke egress during claim rollback", "sandbox", sandboxID, errs.LogAttr(revErr))
	}
	if txErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		if _, err := dbgen.New(tx).MarkSandboxTerminated(bg, dbgen.MarkSandboxTerminatedParams{
			LastError: publicSandboxFailure(cause),
			ID:        sandboxID,
		}); err != nil {
			return err
		}
		_, err := dbgen.New(tx).MarkVMDeleting(bg, vm.ID)
		return err
	}); txErr != nil {
		slog.Warn("silo failed to record claim rollback in db", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(txErr))
	}
	if cleanErr := s.cleanupVM(bg, vm); cleanErr != nil {
		slog.Warn("silo deferred failed claim VM cleanup", "sandbox", sandboxID, "vm", vm.ID, errs.LogAttr(cleanErr))
	}
}

func (s *Service) finalizeClaimedSandbox(ctx context.Context, params claimFinalizeParams) (types.SandboxDelivery, error) {
	directPolicy, err := s.activateVM(ctx, activationParams{
		VM:             params.vm,
		SandboxID:      params.sandboxID,
		TenantID:       params.principal.TenantID,
		Settings:       params.settings,
		ActiveRevision: params.settings.ActiveRevision,
		ResetIdentity:  params.resetIdentity,
	})
	if err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	if err := s.persistVMRunning(ctx, params.vm, params.settings.Policy.Mode, directPolicy); err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	settings := params.settings
	settings.Deadline = time.Now().UTC().Add(time.Duration(settings.TTLSeconds) * time.Second)
	if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).UpdateSandboxRunning(ctx, dbgen.UpdateSandboxRunningParams{
			VmID:     params.vm.ID,
			Settings: store.MarshalDoc(settings),
			ID:       params.sandboxID,
		}))
	}); err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	view, err := s.catalog.Get(ctx, params.principal, params.sandboxID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	return types.SandboxDelivery{
		Sandbox: view,
		Token:   params.token,
	}, nil
}

type warmClaimParams struct {
	TenantID   string
	Shape      types.Shape
	SnapshotID string
	SandboxID  string
}

type warmImageClaimParams struct {
	TenantID    string
	ImageDigest string
	Shape       types.Shape
	SandboxID   string
}

type warmClaimTarget struct {
	TenantID  string
	SandboxID string
}

// tryClaimWarmVMInTx claims the oldest ready warm VM matching (Shape, SnapshotID)
// inside the caller's write transaction.
func (s *Service) tryClaimWarmVMInTx(ctx context.Context, tx *sql.Tx, params warmClaimParams) (VMRecord, bool, error) {
	q := dbgen.New(tx)
	rows, err := q.ListWarmVMsForTarget(ctx, dbgen.ListWarmVMsForTargetParams{
		Vcpus:             int64(params.Shape.VCPUs),
		MemoryMib:         params.Shape.MemoryMiB,
		DiskMib:           params.Shape.DiskMiB,
		BackingSnapshotID: params.SnapshotID,
	})
	if err != nil {
		return VMRecord{}, false, err
	}
	return claimFirstReadyWarmVMInTx(ctx, q, rows, warmClaimTarget{
		TenantID:  params.TenantID,
		SandboxID: params.SandboxID,
	})
}

// tryClaimWarmVMByImageInTx claims the oldest ready warm VM matching
// (ImageDigest, Shape) backed by a system golden snapshot inside the caller's
// write transaction for image claims.
func (s *Service) tryClaimWarmVMByImageInTx(ctx context.Context, tx *sql.Tx, params warmImageClaimParams) (VMRecord, bool, error) {
	q := dbgen.New(tx)
	rows, err := q.ListWarmVMsForImageShape(ctx, dbgen.ListWarmVMsForImageShapeParams{
		ImageDigest: params.ImageDigest,
		Vcpus:       int64(params.Shape.VCPUs),
		MemoryMib:   params.Shape.MemoryMiB,
		DiskMib:     params.Shape.DiskMiB,
	})
	if err != nil {
		return VMRecord{}, false, err
	}
	return claimFirstReadyWarmVMInTx(ctx, q, rows, warmClaimTarget{
		TenantID:  params.TenantID,
		SandboxID: params.SandboxID,
	})
}

func claimFirstReadyWarmVMInTx(ctx context.Context, q *dbgen.Queries, rows []dbgen.Vm, target warmClaimTarget) (VMRecord, bool, error) {
	for _, row := range rows {
		if row.State != "running" || row.SandboxID != "" {
			continue
		}
		affected, err := q.ClaimWarmVM(ctx, dbgen.ClaimWarmVMParams{
			TenantID:  target.TenantID,
			SandboxID: target.SandboxID,
			ID:        row.ID,
		})
		if err != nil {
			return VMRecord{}, false, err
		}
		if affected != 1 {
			continue
		}
		vm, err := decodeVMRow(row)
		if err != nil {
			return VMRecord{}, false, err
		}
		vm.Purpose = "sandbox"
		vm.TenantID = target.TenantID
		vm.SandboxID = target.SandboxID
		return vm, true, nil
	}
	return VMRecord{}, false, nil
}
