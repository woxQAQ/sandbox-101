package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

const claimAction = "claim"

// ClaimAdmission carries the prepared command and its identity for claim retries.
type ClaimAdmission struct {
	PreparedCommand

	// CallerRole is the durable role of the admitting principal. It replaces
	// the former request MAC for idempotent retry comparisons.
	CallerRole string
}

// AdmitClaim accepts one tenant claim and returns the operation responsible for delivery.
// A matching retry resumes the original operation, including while the node is draining.
//
// A claim names either a published snapshot (clone/restore) or an image digest
// and shape (cold start). Snapshot claims may be served from a configured warm
// pool; cold claims verify the local image material before admission.
func (sb *Sandboxes) AdmitClaim(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error) {
	var empty workflow.State
	if principal.TenantID == "" || principal.SandboxID != "" {
		return empty, fmt.Errorf("%w: claim requires tenant authority without sandbox scope", errs.ErrInvalid)
	}
	if command.Action != claimAction {
		return empty, fmt.Errorf("%w: claim requires the claim action", errs.ErrInvalid)
	}
	if key == "" || len(key) > 256 {
		return empty, fmt.Errorf("%w: claim requires a key of 1..256 bytes", errs.ErrInvalid)
	}
	// Replay uses the original command even when host limits have changed.
	unlock := sb.tenantIdempotencyLocks.Lock(principal.TenantID, key)
	defer unlock()
	if accepted, found, err := sb.resumeIfAccepted(ctx, principal, key, command); found || err != nil {
		return accepted, err
	}
	snapshotClaim := command.SnapshotID != ""
	if snapshotClaim == (command.Image != "") {
		return empty, fmt.Errorf("%w: claim requires exactly one of snapshot or image source", errs.ErrInvalid)
	}
	if snapshotClaim && command.Shape != (types.Shape{}) {
		return empty, fmt.Errorf("%w: snapshot claim fixes its own shape", errs.ErrInvalid)
	}
	if sb.guest == nil {
		return empty, fmt.Errorf("%w: claim requires guest effects", errs.ErrInvalid)
	}
	prepared, err := sb.admissionPolicy.PrepareCommand(principal, command)
	if err != nil {
		return empty, err
	}
	admission := ClaimAdmission{
		PreparedCommand: *prepared,
		CallerRole:      workflow.CallerRole(principal),
	}
	// Drain closes admission for new claims.
	if sb.admissionGate.Draining() {
		return empty, fmt.Errorf("%w: node is draining", errs.ErrExhausted)
	}
	var spec ProvisionSpec
	var request ProvisionRequest
	var restore *snapshotAdmission
	if snapshotClaim {
		verifiedSource, err := sb.snapshotProofs.LoadPublishedRestoreSource(ctx, sb.store.Database, principal.TenantID, command.SnapshotID)
		if err != nil {
			return empty, err
		}
		if err = machine.VerifyRestoreSourceFiles(verifiedSource); err != nil {
			return empty, err
		}
		manifest := verifiedSource.Snapshot.Manifest
		if err = loomtypes.CheckConfig(&manifest.Config); err != nil {
			return empty, err
		}
		if err = sb.backend.ValidateHostConfig(ctx, manifest.Config); err != nil {
			return empty, err
		}
		currentImage, err := image.LoadManifest(ctx, sb.store.Database, manifest.Config.Image)
		if err != nil {
			return empty, err
		}
		var frozenImage erofs.ImageManifest
		if err = json.Unmarshal(manifest.Image, &frozenImage); err != nil {
			return empty, err
		}
		if !reflect.DeepEqual(currentImage, frozenImage) {
			return empty, fmt.Errorf("%w: clone image publication changed", errs.ErrConflict)
		}
		if err = image.VerifyFiles(currentImage, filepath.Join(sb.store.Directory, "images", currentImage.Digest[7:])); err != nil {
			return empty, err
		}
		spec = ProvisionSpec{
			TenantID:   principal.TenantID,
			Image:      manifest.Config.Image,
			Shape:      manifest.Config.Shape,
			SnapshotID: verifiedSource.Snapshot.ID,
		}
		if err = sb.fault("claim_source_verified"); err != nil {
			return empty, err
		}
		if sb.warmClaims != nil {
			if warm, found, err := sb.warmClaims.TryAdmit(ctx, WarmClaimRequest{
				Principal: principal,
				Key:       key,
				Admission: admission,
				Spec:      spec,
				Restore:   verifiedSource,
			}); found || err != nil {
				return warm, err
			}
		}
		restore = PublishedSnapshot(verifiedSource)
		request = ProvisionRequest{
			TenantID: principal.TenantID,
			Key:      key,
			Spec:     spec,
			Image:    currentImage,
			OperationRequest: machine.NewProvisionOperationRequest(machine.CloneRequest{
				TenantID:   principal.TenantID,
				Key:        key,
				SnapshotID: command.SnapshotID,
			}, &admission.Command),
		}
	} else {
		spec = ProvisionSpec{
			TenantID: principal.TenantID,
			Image:    command.Image,
			Shape:    command.Shape,
		}
		if err = spec.ValidateConfig(); err != nil {
			return empty, fmt.Errorf("%w: %s", errs.ErrInvalid, err)
		}
		config := spec.Config()
		if err = loomtypes.CheckConfig(&config); err != nil {
			return empty, err
		}
		if err = sb.backend.ValidateHostConfig(ctx, config); err != nil {
			return empty, err
		}
		manifest, err := image.LoadManifest(ctx, sb.store.Database, spec.Image)
		if errors.Is(err, sql.ErrNoRows) {
			return empty, errs.ErrNotFound
		}
		if err != nil {
			return empty, err
		}
		if err = image.VerifyFiles(manifest, filepath.Join(sb.store.Directory, "images", manifest.Digest[7:])); err != nil {
			return empty, err
		}
		request = ProvisionRequest{
			TenantID: principal.TenantID,
			Key:      key,
			Spec:     spec,
			Image:    manifest,
			OperationRequest: machine.NewProvisionOperationRequest(machine.FreshRequest{
				TenantID: principal.TenantID,
				Key:      key,
				Image:    spec.Image,
				Shape:    command.Shape,
			}, &admission.Command),
		}
	}
	// Provisioning admits the selected request together with the tenant claim.
	return sb.provisioning.Admit(ctx, ProvisionAdmission{
		Request: request,
		Restore: restore,
		Claim:   &admission,
	})
}
