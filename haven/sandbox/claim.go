package sandbox

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/supply"
)

const claimAction = "claim"

// ClaimAdmission carries the prepared command and its identity for claim retries.
type ClaimAdmission struct {
	PreparedCommand
	// MAC is the message authentication code that binds the caller and original
	// command, including host secret values, for comparison on idempotent retries.
	MAC string
}

// AdmitClaim accepts one tenant claim and returns the operation responsible for delivery.
// A matching retry resumes the original operation, including while the node is draining.
//
// New claims verify template and image materials before attempting warm delivery
// or submitting a provision request.
func (sb *Sandboxes) AdmitClaim(ctx context.Context, principal authorization.Principal, key string, command operation.Intent) (operation.State, error) {
	var empty operation.State
	// Claim produces guest-side effects, so a daemon without a real guest
	// runtime cannot admit. The principal must be tenant-scoped: a credential
	// already bound to a sandbox may not claim new ones. The intent shape and
	// the 1..256 byte idempotency key are fixed parts of the operation contract.
	if sb.guest == nil {
		return empty, fmt.Errorf("%w: claim requires guest effects", errs.ErrInvalid)
	}
	if principal.TenantID == "" || principal.SandboxID != "" {
		return empty, fmt.Errorf("%w: claim requires tenant authority without sandbox scope", errs.ErrInvalid)
	}
	if command.Action != claimAction || command.TemplateID == "" {
		return empty, fmt.Errorf("%w: claim requires the claim action and a template", errs.ErrInvalid)
	}
	if key == "" || len(key) > 256 {
		return empty, fmt.Errorf("%w: claim requires a key of 1..256 bytes", errs.ErrInvalid)
	}
	// Validate settings before taking the per-key guard. Only redacted values may be frozen.
	// The MAC binds caller and original command (including host secret values) so
	// that a retry proves it carries the same command, not merely the same key.
	// Both are computed outside the critical section to keep it short.
	prepared, err := sb.admissionPolicy.PrepareCommand(command)
	if err != nil {
		return empty, err
	}
	admission := ClaimAdmission{
		PreparedCommand: *prepared,
		MAC:             sb.identity.CommandMAC(principal, command),
	}
	unlock := sb.tenantIdempotencyLocks.Lock(principal.TenantID, key)
	defer unlock()
	// Handle retries before checking drain so accepted work can finish.
	if operation, found, err := sb.resumeIfAccepted(ctx, principal, key, operation.CommandCredentials{
		MAC:     admission.MAC,
		Secrets: prepared.Secrets,
	}); found || err != nil {
		return operation, err
	}
	// Drain closes admission for new claims.
	if sb.availability.IsDraining() {
		return empty, fmt.Errorf("%w: node is draining", errs.ErrExhausted)
	}
	// Verify the owned template and its local image before reserving resources.
	// The layers run from declaration to physical material: tenant ownership,
	// static config shape, this host's backend capacity, then the on-disk image
	// files matching the manifest digest.
	template, err := supply.NewTemplateCatalog(sb.store.Database).Owned(ctx, principal.TenantID, command.TemplateID)
	if err != nil {
		return empty, err
	}
	if err = host.CheckConfig(&template.Config); err != nil {
		return empty, err
	}
	if err = sb.backend.ValidateHostConfig(ctx, template.Config); err != nil {
		return empty, err
	}
	manifest, err := image.LoadManifest(ctx, sb.store.Database, template.Config.Image)
	if err != nil {
		return empty, err
	}
	if err = image.VerifyFiles(manifest, filepath.Join(sb.store.Directory, "images", manifest.Digest[7:])); err != nil {
		return empty, err
	}
	// Prefer a ready warm VM from this snapshot. Otherwise prepare a clone or fresh request.
	request := supply.ProvisionRequest{
		TenantID: principal.TenantID,
		Key:      key,
		Template: template,
		Image:    manifest,
	}
	if template.SnapshotID != "" {
		// The restore source is a frozen historical proof, not current state.
		// The template config must still equal the config frozen into the
		// snapshot, and the snapshot files themselves must verify on disk.
		verifiedSource, err := sb.snapshotProofs.LoadSnapshotSourceForRestore(ctx, sb.store.Database, principal.TenantID, template.SnapshotID)
		if err != nil {
			return empty, err
		}
		if !template.Config.Equal(verifiedSource.Snapshot.Manifest.Config) {
			return empty, fmt.Errorf("%w: template snapshot shape/image differs", errs.ErrConflict)
		}
		if err = machine.VerifyRestoreSourceFiles(verifiedSource); err != nil {
			return empty, err
		}
		if warm, found, err := sb.warmClaims.Admit(ctx, WarmClaimRequest{
			Principal: principal,
			Key:       key,
			Admission: admission,
			Template:  template,
			Restore:   verifiedSource,
		}); found || err != nil {
			return warm, err
		}
		request.Restore = &verifiedSource
		request.OperationRequest = machine.NewProvisionOperationRequest(machine.CloneRequest{
			TenantID:   principal.TenantID,
			Key:        key,
			SnapshotID: template.SnapshotID,
		}, &admission.Command)
	} else {
		request.OperationRequest = machine.NewProvisionOperationRequest(machine.FreshRequest{
			TenantID:   principal.TenantID,
			Key:        key,
			TemplateID: template.ID,
		}, &admission.Command)
	}
	// Provisioning admits the selected request together with the tenant claim.
	return sb.provisioning.Admit(ctx, ProvisionAdmission{
		Request: request,
		Claim:   &admission,
	})
}
