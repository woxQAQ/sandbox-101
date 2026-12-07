package auth

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"

	"github.com/woxQAQ/silo/internal/errs"
)

// Domain errors describing authentication and authorization boundaries.
var (
	ErrUnauthenticated = errors.New("unauthenticated")
	ErrForbidden       = errors.New("forbidden")
	ErrNotVisible      = errors.New("object outside principal scope")
)

// TenantTokenReader resolves a tenant ID from the digest of its bearer token.
type TenantTokenReader interface {
	// TenantForTokenDigest returns the tenant whose persisted token digest matches.
	TenantForTokenDigest(ctx context.Context, tokenDigest string) (string, error)
}

// CapabilityReader resolves an active sandbox-scoped principal using the caller's token digest.
type CapabilityReader interface {
	// FindSandboxPrincipal returns the non-terminated sandbox whose committed token digest matches.
	FindSandboxPrincipal(ctx context.Context, tokenDigest string) (Principal, error)
}

// Authenticator resolves an administrator, tenant, or sandbox capability.
type Authenticator struct {
	adminToken string
	tenants    TenantTokenReader
	sandboxes  CapabilityReader
}

func NewAuthenticator(adminToken string, tenants TenantTokenReader, sandboxes CapabilityReader) *Authenticator {
	return &Authenticator{
		adminToken: adminToken,
		tenants:    tenants,
		sandboxes:  sandboxes,
	}
}

func (a *Authenticator) Authenticate(ctx context.Context, token string) (Principal, error) {
	if token == "" {
		return Principal{}, errs.Fail(ErrUnauthenticated, "auth.authenticate")
	}
	if a.adminToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(a.adminToken)) == 1 {
		return Principal{
			TenantID: "root",
			Root:     true,
		}, nil
	}
	digest := TokenDigest(token)
	tenant, err := a.tenants.TenantForTokenDigest(ctx, digest)
	if err == nil {
		return Principal{
			TenantID: tenant,
		}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Principal{}, err
	}
	principal, err := a.sandboxes.FindSandboxPrincipal(ctx, digest)
	if err == nil {
		return principal, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Principal{}, err
	}
	return Principal{}, errs.Fail(ErrUnauthenticated, "auth.authenticate")
}
