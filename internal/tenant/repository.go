// Package tenant owns tenant credentials, admission limits, and tenant-level
// quota accounting (sandbox slots and storage charges). Node-wide physical host
// budgets live in store.
package tenant

import (
	"context"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant/internal/dbgen"
)

// Repository reads and writes tenant token digests and admission limits through
// the database or transaction supplied to NewRepository.
type Repository struct {
	queries *dbgen.Queries
}

func NewRepository(db store.DBTX) *Repository {
	return &Repository{
		queries: dbgen.New(db),
	}
}

// Limits is the persisted tenant admission budget, without bearer credentials.
type Limits struct {
	MaxSandboxes  int64
	MaxStorageMiB int64
}

func LoadLimits(ctx context.Context, db store.DBTX, tenantID string) (Limits, error) {
	row, err := dbgen.New(db).GetTenantLimits(ctx, tenantID)
	return Limits{
		MaxSandboxes:  row.MaxSandboxes,
		MaxStorageMiB: row.MaxStorageMib,
	}, err
}

func (r *Repository) PutTenant(ctx context.Context, id, token string, limits Limits) error {
	return store.RequireOne(r.queries.PutTenant(ctx, dbgen.PutTenantParams{
		ID:            id,
		TokenHash:     auth.TokenDigest(token),
		MaxSandboxes:  limits.MaxSandboxes,
		MaxStorageMib: limits.MaxStorageMiB,
	}))
}

// TenantForTokenDigest implements auth.TenantTokenReader.
func (r *Repository) TenantForTokenDigest(ctx context.Context, tokenDigest string) (string, error) {
	return r.queries.TenantForToken(ctx, tokenDigest)
}
