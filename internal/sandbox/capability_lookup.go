package sandbox

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/credentials"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
)

type CapabilityLookup struct {
	queries *dbgen.Queries
}

func NewCapabilityLookup(db store.DBTX) *CapabilityLookup {
	return &CapabilityLookup{
		queries: dbgen.New(db),
	}
}

// FindSandboxPrincipal resolves the sandbox whose committed token digest
// matches the presented credential. Terminated sandboxes only answer retired
// history lookups.
func (r *CapabilityLookup) FindSandboxPrincipal(ctx context.Context, includeRetired bool, tokenDigest string) (auth.Principal, error) {
	subject, err := r.queries.GetSandboxByTokenDigest(ctx, tokenDigest)
	if err != nil {
		return auth.Principal{}, err
	}
	if subject.ID == "" || subject.Tenant == "" {
		return auth.Principal{}, fmt.Errorf("%w: incomplete sandbox identity", errs.ErrManualRecovery)
	}
	if subject.State == "terminated" && !includeRetired {
		return auth.Principal{}, sql.ErrNoRows
	}
	return auth.Principal{
		TenantID:  subject.Tenant,
		SandboxID: subject.ID,
	}, nil
}

// EnsureSandboxCredential returns the sandbox's token from the private
// credential directory, creating it exclusively before first delivery, and
// registers its digest in the caller's frozen delivery transaction. A file
// that disagrees with a committed digest stops delivery instead of repairing.
func EnsureSandboxCredential(ctx context.Context, credentialStore *credentials.Store, tx *sql.Tx, tenantID, sandboxID string) error {
	queries := dbgen.New(tx)
	committed, err := queries.GetSandboxTokenDigest(ctx, dbgen.GetSandboxTokenDigestParams{
		ID:     sandboxID,
		Tenant: tenantID,
	})
	if err != nil {
		return err
	}
	if committed != "" {
		// Already delivered; the next read verifies the file against it.
		return nil
	}
	token, err := credentialStore.EnsureSandboxToken(sandboxID, "")
	if err != nil {
		return err
	}
	return store.RequireOne(queries.SetSandboxTokenDigest(ctx, dbgen.SetSandboxTokenDigestParams{
		TokenDigest: credentials.TokenDigest(token),
		ID:          sandboxID,
		Tenant:      tenantID,
	}))
}
