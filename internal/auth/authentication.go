package auth

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/credentials"
	"github.com/woxQAQ/haven/internal/errs"
)

// TenantTokenReader resolves a tenant ID from the digest of its bearer token.
type TenantTokenReader interface {
	// TenantForTokenDigest returns the tenant whose persisted token digest matches.
	TenantForTokenDigest(ctx context.Context, tokenDigest string) (string, error)
}

// CapabilityReader resolves a sandbox-scoped principal using the caller's
// token digest. includeRetired extends the search to terminated sandboxes,
// whose tokens remain valid only for history lookup.
type CapabilityReader interface {
	// FindSandboxPrincipal returns the sandbox whose committed token digest matches.
	FindSandboxPrincipal(ctx context.Context, includeRetired bool, tokenDigest string) (Principal, error)
}

// Authentication resolves an administrator, tenant or sandbox capability. It has
// no workflow runner, runtime effects, transaction ownership or secret registry.
type Authentication struct {
	adminToken string
	tenants    TenantTokenReader
	sandboxes  CapabilityReader
}

func NewAuthentication(adminToken string, tenants TenantTokenReader, sandboxes CapabilityReader) *Authentication {
	return &Authentication{
		adminToken: adminToken,
		tenants:    tenants,
		sandboxes:  sandboxes,
	}
}

func (a *Authentication) Authenticate(ctx context.Context, token string) (Principal, error) {
	return a.authenticate(ctx, token, false)
}

// AuthenticateOperation permits retired capabilities only for history lookup;
// the operation use case must additionally enforce the original operation scope.
func (a *Authentication) AuthenticateOperation(ctx context.Context, token string) (Principal, error) {
	return a.authenticate(ctx, token, true)
}

func (a *Authentication) authenticate(ctx context.Context, token string, includeRetired bool) (Principal, error) {
	if token == "" {
		return Principal{}, fmt.Errorf("%w: not found", errs.ErrNotFound)
	}
	if a.adminToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(a.adminToken)) == 1 {
		return Principal{
			TenantID: "root",
			Root:     true,
		}, nil
	}
	digest := credentials.TokenDigest(token)
	tenant, err := a.tenants.TenantForTokenDigest(ctx, digest)
	if err == nil {
		return Principal{
			TenantID: tenant,
		}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Principal{}, err
	}
	// Sandbox tokens are random per-sandbox values; only their digest is
	// persisted, so authentication looks the sandbox up by that digest.
	principal, err := a.sandboxes.FindSandboxPrincipal(ctx, includeRetired, digest)
	if err == nil {
		return principal, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Principal{}, err
	}
	return Principal{}, fmt.Errorf("%w: not found", errs.ErrNotFound)
}
