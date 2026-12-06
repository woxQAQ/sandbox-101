package gc

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/woxQAQ/haven/types"
)

// DefaultCredentialGracePeriod retains newly created secret versions long enough
// for an in-flight claim or configure to reference them before GC can sweep them.
const DefaultCredentialGracePeriod = 10 * time.Minute

func (c *Collector) effectiveCredentialGrace() time.Duration {
	if c.credentialGracePeriod < 0 {
		return 0
	}
	if c.credentialGracePeriod == 0 {
		return DefaultCredentialGracePeriod
	}
	return c.credentialGracePeriod
}

type credCollectParams struct {
	DryRun     bool
	Now        time.Time
	Referenced map[string]bool
}

func (c *Collector) collectCredentials(ctx context.Context, params credCollectParams, report *types.GCReport) error {
	if c.store.Credentials == nil {
		return nil
	}
	ids, err := c.store.Credentials.SecretVersionIDs()
	if err != nil {
		report.Blocked = true
		report.Deferred = append(report.Deferred, types.GCItem{
			Kind:   "credential_secret",
			Reason: "credential secret directory could not be verified",
		})
		return nil
	}
	grace := c.effectiveCredentialGrace()
	for _, id := range ids {
		version, err := c.store.Credentials.ReadSecretVersion(id)
		if err != nil {
			report.Blocked = true
			report.Deferred = append(report.Deferred, types.GCItem{
				Kind:   "credential_secret",
				ID:     id,
				Reason: "credential version could not be verified",
			})
			continue
		}
		if params.Referenced[id] {
			report.Roots = append(report.Roots, types.GCRoot{
				Kind: "credential_secret",
				ID:   id,
				Path: filepath.Join(c.store.Credentials.Directory(), "secrets", id),
			})
			continue
		}
		if grace > 0 && params.Now.Sub(version.CreatedAt) < grace {
			report.Deferred = append(report.Deferred, types.GCItem{
				Kind:     "credential_secret",
				ID:       id,
				TenantID: version.Tenant,
				Reason:   "within creation grace period",
			})
			continue
		}
		item := types.GCItem{
			Kind:     "credential_secret",
			ID:       id,
			TenantID: version.Tenant,
		}
		report.Candidates = append(report.Candidates, item)
		if params.DryRun {
			continue
		}
		// Re-check reachability right before unlinking to avoid racing a concurrent claim/configure.
		freshRefs, refErr := c.sandbox.ActiveReferences(ctx)
		if refErr != nil {
			item.Reason = refErr.Error()
			report.Deferred = append(report.Deferred, item)
			continue
		}
		if freshRefs.CredentialVersions[id] {
			item.Reason = "credential version became referenced"
			report.Deferred = append(report.Deferred, item)
			continue
		}
		if delErr := c.store.Credentials.DeleteSecretVersion(id); delErr != nil && !errors.Is(delErr, os.ErrNotExist) {
			item.Reason = delErr.Error()
			report.Deferred = append(report.Deferred, item)
			continue
		}
		report.Collected = append(report.Collected, item)
	}
	return nil
}
