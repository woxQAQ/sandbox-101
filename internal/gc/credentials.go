package gc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/gc/internal/dbgen"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// DefaultCredentialGracePeriod retains newly created secret versions long enough
// for an in-flight claim or configure to reference them before GC can sweep them.
const DefaultCredentialGracePeriod = 10 * time.Minute

var credentialVersionRefPattern = regexp.MustCompile(`cred-[0-9a-f]{24}`)

func (c *Collector) effectiveCredentialGrace() time.Duration {
	if c.credentialGracePeriod < 0 {
		return 0
	}
	if c.credentialGracePeriod == 0 {
		return DefaultCredentialGracePeriod
	}
	return c.credentialGracePeriod
}

// referencedCredentialVersions conservatively collects every cred-* identifier
// referenced by a non-terminated sandbox's settings, an unfinished operation
// request, or an unfinished operation step input.
func referencedCredentialVersions(ctx context.Context, tx *sql.Tx) (map[string]bool, error) {
	queries := dbgen.New(tx)
	referenced := map[string]bool{}
	settingsRows, err := queries.ListActiveSandboxSettings(ctx)
	if err != nil {
		return nil, err
	}
	for _, raw := range settingsRows {
		settings, present, err := store.UnmarshalDoc[sandbox.Settings](raw)
		if err != nil {
			return nil, fmt.Errorf("%w: unreadable active sandbox settings", errs.ErrManualRecovery)
		}
		if present && settings.CredentialsVersion != "" {
			referenced[settings.CredentialsVersion] = true
		}
	}
	requests, err := queries.ListUnfinishedOperationRequests(ctx)
	if err != nil {
		return nil, err
	}
	for _, raw := range requests {
		for _, match := range credentialVersionRefPattern.FindAllString(string(raw), -1) {
			referenced[match] = true
		}
	}
	steps, err := queries.ListGCStepInputs(ctx)
	if err != nil {
		return nil, err
	}
	for _, step := range steps {
		if workflow.IsTerminal(step.Status) || step.StepKey == "gc" {
			continue
		}
		for _, match := range credentialVersionRefPattern.FindAllString(string(step.Input), -1) {
			referenced[match] = true
		}
	}
	return referenced, nil
}

func (c *Collector) inventoryCredentials(ctx context.Context, tx *sql.Tx, now time.Time, report *types.GCReport) error {
	if c.store.Credentials == nil {
		return nil
	}
	referenced, err := referencedCredentialVersions(ctx, tx)
	if err != nil {
		return err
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
		if referenced[id] {
			report.Roots = append(report.Roots, types.GCRoot{
				Kind: "credential_secret",
				ID:   id,
				Path: filepath.Join(c.store.Credentials.Directory(), "secrets", id),
			})
			continue
		}
		if grace > 0 && now.Sub(version.CreatedAt) < grace {
			report.Deferred = append(report.Deferred, types.GCItem{
				Kind:     "credential_secret",
				ID:       id,
				TenantID: version.Tenant,
				Reason:   "within creation grace period",
			})
			continue
		}
		report.Candidates = append(report.Candidates, types.GCItem{
			Kind:     "credential_secret",
			ID:       id,
			TenantID: version.Tenant,
		})
	}
	return nil
}

// collectCredentialSecret re-checks reachability and grace period in a fresh
// read snapshot before unlinking one unreferenced secret version file.
func (c *Collector) collectCredentialSecret(ctx context.Context, item types.GCItem) error {
	if c.store.Credentials == nil {
		return fmt.Errorf("%w: credential store unavailable", errs.ErrIncompatible)
	}
	eligible, err := store.WithReadTx(ctx, c.store.Database, func(tx *sql.Tx) (bool, error) {
		referenced, err := referencedCredentialVersions(ctx, tx)
		if err != nil {
			return false, err
		}
		if referenced[item.ID] {
			return false, nil
		}
		version, err := c.store.Credentials.ReadSecretVersion(item.ID)
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if grace := c.effectiveCredentialGrace(); grace > 0 && time.Now().UTC().Sub(version.CreatedAt) < grace {
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	if !eligible {
		return fmt.Errorf("%w: credential version is now referenced or within grace period", errs.ErrConflict)
	}
	return c.store.Credentials.DeleteSecretVersion(item.ID)
}
