package auth_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
)

func TestAuthenticatorResolvesRootTenantAndSandboxCapabilities(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tenantToken := "tenant-secret-token"
	sandboxToken := "sandbox-secret-token"
	authenticator := auth.NewAuthenticator(
		"root-secret-token",
		tenantReaderStub{
			byDigest: map[string]string{
				auth.TokenDigest(tenantToken): "tenant-a",
			},
		},
		capabilityReaderStub{
			byDigest: map[string]auth.Principal{
				auth.TokenDigest(sandboxToken): {
					TenantID:  "tenant-a",
					SandboxID: "sb-1",
				},
			},
		},
	)

	root, err := authenticator.Authenticate(ctx, "root-secret-token")
	if err != nil || !root.Root || root.TenantID != "root" || root.SandboxID != "" {
		t.Fatalf("root auth = %+v, %v", root, err)
	}

	tenantPrincipal, err := authenticator.Authenticate(ctx, tenantToken)
	if err != nil || tenantPrincipal != (auth.Principal{
		TenantID: "tenant-a",
	}) {
		t.Fatalf("tenant auth = %+v, %v", tenantPrincipal, err)
	}

	sandboxPrincipal, err := authenticator.Authenticate(ctx, sandboxToken)
	if err != nil || sandboxPrincipal != (auth.Principal{
		TenantID:  "tenant-a",
		SandboxID: "sb-1",
	}) {
		t.Fatalf("sandbox auth = %+v, %v", sandboxPrincipal, err)
	}

	for _, invalid := range []string{"", "unknown-token"} {
		if _, err := authenticator.Authenticate(ctx, invalid); !errors.Is(err, errs.ErrNotFound) {
			t.Fatalf("token %q returned %v, want ErrNotFound", invalid, err)
		}
	}
}

func TestAuthenticatorPropagatesBackendErrorsWithoutFallback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sentinel := errors.New("db unavailable")

	t.Run("tenant-lookup-error-short-circuits-sandbox-lookup", func(t *testing.T) {
		t.Parallel()
		sandboxCalled := false
		authenticator := auth.NewAuthenticator(
			"",
			tenantReaderStub{
				err: sentinel,
			},
			capabilityReaderStub{
				onLookup: func() {
					sandboxCalled = true
				},
			},
		)
		if _, err := authenticator.Authenticate(ctx, "any-token"); !errors.Is(err, sentinel) {
			t.Fatalf("Authenticate returned %v, want %v", err, sentinel)
		}
		if sandboxCalled {
			t.Fatal("sandbox capability lookup ran despite non-ErrNoRows tenant error")
		}
	})

	t.Run("sandbox-lookup-error-propagates", func(t *testing.T) {
		t.Parallel()
		authenticator := auth.NewAuthenticator(
			"",
			tenantReaderStub{},
			capabilityReaderStub{
				err: sentinel,
			},
		)
		if _, err := authenticator.Authenticate(ctx, "any-token"); !errors.Is(err, sentinel) {
			t.Fatalf("Authenticate returned %v, want %v", err, sentinel)
		}
	})
}

type tenantReaderStub struct {
	byDigest map[string]string
	err      error
}

func (s tenantReaderStub) TenantForTokenDigest(_ context.Context, tokenDigest string) (string, error) {
	if s.err != nil {
		return "", s.err
	}
	if id, ok := s.byDigest[tokenDigest]; ok {
		return id, nil
	}
	return "", sql.ErrNoRows
}

type capabilityReaderStub struct {
	byDigest map[string]auth.Principal
	err      error
	onLookup func()
}

func (s capabilityReaderStub) FindSandboxPrincipal(_ context.Context, tokenDigest string) (auth.Principal, error) {
	if s.onLookup != nil {
		s.onLookup()
	}
	if s.err != nil {
		return auth.Principal{}, s.err
	}
	if principal, ok := s.byDigest[tokenDigest]; ok {
		return principal, nil
	}
	return auth.Principal{}, sql.ErrNoRows
}
