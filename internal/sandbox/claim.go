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

// Claim provisions a sandbox from an image or tenant template.
func (s *Service) Claim(
	ctx context.Context,
	principal auth.Principal,
	key string,
	req types.ClaimSandboxRequest,
) (types.SandboxDelivery, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.SandboxDelivery{}, errs.Fail(auth.ErrForbidden, "sandbox.claim")
	}
	if (req.Image == "") == (req.TemplateID == "") {
		return types.SandboxDelivery{}, errs.InvalidInput("sandbox.claim", "claim requires exactly one of image or template_id")
	}
	if req.Image != "" && req.Shape == nil {
		return types.SandboxDelivery{}, errs.InvalidInput("sandbox.claim", "image claim requires shape")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		RejectDraining: true,
		Action:         idemActionClaim,
		Request:        canonicalClaimRequest(req),
	}, func(guard *idemGuard) (types.SandboxDelivery, error) {
		settings, err := s.prepareSettings(principal, settingsInput{
			Env:                req.Env,
			Metadata:           req.Metadata,
			Policy:             req.Policy,
			CredentialsVersion: req.CredentialsVersion,
			TTLSeconds:         req.TTLSeconds,
			OnExpire:           req.OnExpire,
			AutoRenew:          req.AutoRenew,
		})
		if err != nil {
			return types.SandboxDelivery{}, err
		}
		candidate, err := s.resolveImageOrTemplate(ctx, principal, req)
		if err != nil {
			return types.SandboxDelivery{}, err
		}
		candidate.allowWarm = true
		return s.provisionSandbox(ctx, principal, settings, candidate, guard)
	})
}

// ClaimCheckpoint clones a single checkpoint without consulting the warm pool.
func (s *Service) ClaimCheckpoint(ctx context.Context, principal auth.Principal, key, id string, req types.ClaimCheckpointRequest) (types.SandboxDelivery, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.SandboxDelivery{}, errs.Fail(auth.ErrForbidden, "sandbox.claim_checkpoint")
	}
	if id == "" {
		return types.SandboxDelivery{}, errs.InvalidInput("sandbox.claim_checkpoint", "checkpoint id is required")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		RejectDraining: true,
		Action:         idemActionClaimCheckpoint,
		Request: struct {
			CheckpointID string                       `json:"checkpoint_id"`
			Request      types.ClaimCheckpointRequest `json:"request"`
		}{id, canonicalClaimCheckpointRequest(req)},
	}, func(guard *idemGuard) (types.SandboxDelivery, error) {
		settings, err := s.prepareSettings(principal, settingsInput{
			Env:                req.Env,
			Metadata:           req.Metadata,
			Policy:             req.Policy,
			CredentialsVersion: req.CredentialsVersion,
			TTLSeconds:         req.TTLSeconds,
			OnExpire:           req.OnExpire,
			AutoRenew:          req.AutoRenew,
		})
		if err != nil {
			return types.SandboxDelivery{}, err
		}
		candidate, err := s.resolveSnapshotClaim(ctx, principal, resourceRef{
			kind: checkpointKind,
			id:   id,
		}, req.Shape)
		if err != nil {
			return types.SandboxDelivery{}, err
		}
		return s.provisionSandbox(ctx, principal, settings, candidate, guard)
	})
}

func (s *Service) provisionSandbox(ctx context.Context, principal auth.Principal, settings Settings, candidate claimCandidate, guard *idemGuard) (types.SandboxDelivery, error) {
	if candidate.release != nil {
		defer candidate.release()
	}
	sbID := newID("sb-")
	token, digest, err := s.issueSandboxToken(sbID)
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	now := time.Now().UTC()
	settings.Deadline = now.Add(time.Duration(settings.TTLSeconds) * time.Second)
	settings.ActiveEpoch = s.epoch
	settings.ActiveRevision = 1
	vm, method, err := s.reserveClaim(ctx, candidate, dbgen.InsertSandboxParams{
		ID:             sbID,
		TenantID:       principal.TenantID,
		State:          types.StateProvisioning,
		ImageDigest:    candidate.image,
		Vcpus:          int64(candidate.shape.VCPUs),
		MemoryMib:      candidate.shape.MemoryMiB,
		DiskMib:        candidate.shape.DiskMiB,
		CreationEpoch:  s.epoch,
		TokenDigest:    digest,
		Settings:       store.MarshalDoc(settings),
		ConfigRevision: 1,
		CreatedAt:      now.Format(time.RFC3339Nano),
	})
	if err != nil {
		return types.SandboxDelivery{}, err
	}
	guard.MarkMutated()
	if err := s.launchClaim(ctx, vm, method, candidate); err != nil {
		s.rollbackFailedClaim(sbID, vm, err)
		return types.SandboxDelivery{}, err
	}
	return s.finalizeClaimedSandbox(ctx, claimFinalizeParams{
		principal: principal,
		sandboxID: sbID,
		token:     token,
		vm:        vm,
		settings:  settings,
		method:    method,
	})
}

// Once reserved, a failed launch must roll back this VM, never retry another tier.
func (s *Service) launchClaim(ctx context.Context, vm VMRecord, method string, candidate claimCandidate) error {
	switch method {
	case types.ProvisionCold:
		return s.startColdVM(ctx, vm)
	case types.ProvisionClone:
		return s.startClonedVM(ctx, vm, candidate.snap, candidate.manifest)
	case types.ProvisionWarm:
		return nil
	default:
		return ErrIncompatible
	}
}

type claimFinalizeParams struct {
	principal auth.Principal
	sandboxID string
	token     string
	vm        VMRecord
	settings  Settings
	method    string
}

type claimCandidate struct {
	allowWarm bool
	image     string
	shape     types.Shape
	resource  resourceRef
	snap      dbgen.Snapshot
	manifest  SnapshotManifest
	release   func()
}

func (s *Service) resolveImage(ctx context.Context, tenantID, input string) (string, error) {
	if s.images == nil {
		return "", errs.Fail(ErrIncompatible, "sandbox.resolve_image.resolver_unavailable")
	}
	digest, err := s.images.Resolve(ctx, tenantID, input)
	if errors.Is(err, sql.ErrNoRows) {
		return "", errs.Mark(err, ErrNotFound, "sandbox.resolve_image")
	}
	if err != nil {
		return "", err
	}
	if _, err := image.LoadVerifiedManifest(ctx, s.database, s.dataDir, digest); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", errs.Mark(err, ErrNotFound, "sandbox.load_image")
		}
		return "", errs.Mark(err, ErrIncompatible, "sandbox.load_image")
	}
	return digest, nil
}

func (s *Service) resolveImageOrTemplate(ctx context.Context, principal auth.Principal, req types.ClaimSandboxRequest) (claimCandidate, error) {
	if req.TemplateID != "" {
		return s.resolveSnapshotClaim(ctx, principal, resourceRef{
			kind: templateKind,
			id:   req.TemplateID,
		}, req.Shape)
	}
	if err := validateShape(*req.Shape); err != nil {
		return claimCandidate{}, err
	}
	digest, err := s.resolveImage(ctx, principal.TenantID, req.Image)
	if err != nil {
		return claimCandidate{}, err
	}
	c := claimCandidate{
		image: digest,
		shape: *req.Shape,
	}
	if s.bootCacheWanted(bootCacheKey(c.image, c.shape)) {
		cache, err := s.probeBootCache(ctx, c.image, c.shape)
		if err == nil {
			c.snap, c.manifest, c.release = cache.snap, cache.manifest, cache.release
		} else if !errors.Is(err, sql.ErrNoRows) {
			slog.Warn("silo skipped boot cache", "image", c.image, errs.LogAttr(err))
		}
	}
	return c, nil
}

func (s *Service) resolveSnapshotClaim(ctx context.Context, principal auth.Principal, ref resourceRef, shape *types.Shape) (claimCandidate, error) {
	snap, manifest, release, err := s.loadAndPinResource(ctx, principal, ref)
	if err != nil {
		return claimCandidate{}, err
	}
	if manifest.Compatibility != s.backend.Compatibility() || !manifest.HasGuestFeature(snapshot.GuestFeatureWorkloadFreezer) {
		release()
		return claimCandidate{}, errs.Fail(ErrIncompatible, "sandbox.claim_snapshot.compatibility")
	}
	if shape != nil && *shape != manifest.Shape {
		release()
		return claimCandidate{}, errs.InvalidInput("sandbox.claim_snapshot", "snapshot claim cannot override snapshot shape")
	}
	return claimCandidate{
		image:    manifest.Image,
		shape:    manifest.Shape,
		resource: ref,
		snap:     snap,
		manifest: manifest,
		release:  release,
	}, nil
}

func (s *Service) reserveClaim(ctx context.Context, c claimCandidate, row dbgen.InsertSandboxParams) (VMRecord, string, error) {
	var vm VMRecord
	method := types.ProvisionCold
	err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		if c.resource.id != "" {
			if err := c.resource.recheck(ctx, tx, row.TenantID, c.snap); err != nil {
				return err
			}
		} else if c.snap.ID != "" {
			if err := s.recheckBootCache(ctx, tx, c.snap); err != nil {
				if !errors.Is(err, ErrNotFound) {
					return err
				}
				c.snap = dbgen.Snapshot{}
			}
		}
		if err := tenant.CheckBudget(ctx, tx, row.TenantID, tenant.Usage{
			Slots:      1,
			StorageMiB: c.shape.DiskMiB,
		}); err != nil {
			return err
		}
		q := dbgen.New(tx)
		if c.snap.ID != "" {
			method = types.ProvisionClone
			if c.allowWarm {
				warm, claimed, err := claimWarmVM(ctx, q, row, c.snap.ID)
				if err != nil {
					return err
				}
				if claimed {
					vm, method = warm, types.ProvisionWarm
				}
			}
		}
		if method != types.ProvisionWarm {
			allocated, err := s.allocateVMInTx(ctx, tx, vmAllocParams{
				TenantID:          row.TenantID,
				SandboxID:         row.ID,
				Purpose:           "sandbox",
				ImageDigest:       c.image,
				Shape:             c.shape,
				BackingSnapshotID: c.snap.ID,
				HostBytes:         runtimeHostBytes(c.shape),
			})
			if err != nil {
				return err
			}
			vm = allocated
		}
		row.VmID, row.ProvisionSource = vm.ID, method
		return store.RequireOne(q.InsertSandbox(ctx, row))
	})
	return vm, method, err
}

func claimWarmVM(ctx context.Context, q *dbgen.Queries, target dbgen.InsertSandboxParams, snapshotID string) (VMRecord, bool, error) {
	rows, err := q.ListWarmVMsForTarget(ctx, dbgen.ListWarmVMsForTargetParams{
		Vcpus:             target.Vcpus,
		MemoryMib:         target.MemoryMib,
		DiskMib:           target.DiskMib,
		BackingSnapshotID: snapshotID,
	})
	if err != nil {
		return VMRecord{}, false, err
	}
	for _, row := range rows {
		if row.State != "running" || row.TenantID != "" || row.SandboxID != "" || row.ImageDigest != target.ImageDigest {
			continue
		}
		affected, err := q.ClaimWarmVM(ctx, dbgen.ClaimWarmVMParams{
			TenantID:  target.TenantID,
			SandboxID: target.ID,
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
		vm.SandboxID = target.ID
		return vm, true, nil
	}
	return VMRecord{}, false, nil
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
		ResetIdentity:  params.method != types.ProvisionCold,
		ExpectFrozen:   params.method != types.ProvisionCold,
		ExpectUnfrozen: params.method == types.ProvisionCold,
		SyncClock:      params.method == types.ProvisionWarm,
	})
	if err != nil {
		s.rollbackFailedClaim(params.sandboxID, params.vm, err)
		return types.SandboxDelivery{}, err
	}
	if err := s.fault("claim.commit"); err != nil {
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
