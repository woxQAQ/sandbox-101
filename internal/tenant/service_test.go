package tenant_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

func TestPutTenantPersistsDigestAndLimitsAndRotatesToken(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, db, _ := openTenantService(t)
	root := auth.Principal{
		Root:     true,
		TenantID: "root",
	}

	created, err := svc.PutTenant(ctx, root, types.Tenant{
		ID:            "acme",
		Token:         "token-v1",
		MaxSandboxes:  3,
		MaxStorageMiB: 512,
	})
	if err != nil || created.ID != "acme" || created.Token != "" {
		t.Fatalf("PutTenant v1 = %+v, %v", created, err)
	}

	repo := tenant.NewRepository(db)
	gotID, err := repo.TenantForTokenDigest(ctx, auth.TokenDigest("token-v1"))
	if err != nil || gotID != "acme" {
		t.Fatalf("TenantForTokenDigest v1 = %q, %v", gotID, err)
	}
	limits, err := tenant.LoadLimits(ctx, db, "acme")
	if err != nil || limits != (tenant.Limits{
		MaxSandboxes:  3,
		MaxStorageMiB: 512,
	}) {
		t.Fatalf("LoadLimits v1 = %+v, %v", limits, err)
	}

	// Updating an existing tenant rotates its token digest and replaces limits.
	if _, err := svc.PutTenant(ctx, root, types.Tenant{
		ID:            "acme",
		Token:         "token-v2",
		MaxSandboxes:  5,
		MaxStorageMiB: 1024,
	}); err != nil {
		t.Fatalf("PutTenant v2: %v", err)
	}
	if _, err := repo.TenantForTokenDigest(ctx, auth.TokenDigest("token-v1")); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("old token digest still resolved: %v", err)
	}
	gotID, err = repo.TenantForTokenDigest(ctx, auth.TokenDigest("token-v2"))
	if err != nil || gotID != "acme" {
		t.Fatalf("TenantForTokenDigest v2 = %q, %v", gotID, err)
	}
	limits, err = tenant.LoadLimits(ctx, db, "acme")
	if err != nil || limits != (tenant.Limits{
		MaxSandboxes:  5,
		MaxStorageMiB: 1024,
	}) {
		t.Fatalf("LoadLimits v2 = %+v, %v", limits, err)
	}
}

func TestPutTenantAuthorizationValidationAndShutdownGate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, _, lifetime := openTenantService(t)
	root := auth.Principal{
		Root:     true,
		TenantID: "root",
	}

	for _, denied := range []auth.Principal{
		{
			TenantID: "acme",
		},
		{
			Root:      true,
			TenantID:  "root",
			SandboxID: "sb-1",
		},
	} {
		if _, err := svc.PutTenant(ctx, denied, types.Tenant{
			ID:            "other",
			Token:         "secret",
			MaxSandboxes:  1,
			MaxStorageMiB: 128,
		}); !errors.Is(err, errs.ErrForbidden) {
			t.Fatalf("principal %+v PutTenant returned %v, want ErrForbidden", denied, err)
		}
	}

	for _, invalid := range []types.Tenant{
		{
			ID:            "",
			Token:         "secret",
			MaxSandboxes:  1,
			MaxStorageMiB: 128,
		},
		{
			ID:            "acme",
			Token:         "",
			MaxSandboxes:  1,
			MaxStorageMiB: 128,
		},
		{
			ID:            "acme",
			Token:         "secret",
			MaxSandboxes:  -1,
			MaxStorageMiB: 128,
		},
		{
			ID:            "acme",
			Token:         "secret",
			MaxSandboxes:  1,
			MaxStorageMiB: -1,
		},
	} {
		if _, err := svc.PutTenant(ctx, root, invalid); !errors.Is(err, errs.ErrInvalid) {
			t.Fatalf("invalid tenant %+v returned %v, want ErrInvalid", invalid, err)
		}
	}

	if err := lifetime.Close(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutTenant(ctx, root, types.Tenant{
		ID:            "after-close",
		Token:         "secret",
		MaxSandboxes:  1,
		MaxStorageMiB: 128,
	}); err == nil {
		t.Fatal("PutTenant succeeded after lifetime shutdown")
	}
}

func openTenantService(t *testing.T) (*tenant.Service, *store.Database, *syncutil.Lifetime) {
	t.Helper()
	state, err := store.Open(filepath.Join(t.TempDir(), "state"), true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := state.Close(); err != nil {
			t.Error(err)
		}
	})
	lifetime := syncutil.NewLifetime(t.Context())
	gate := syncutil.NewAdmissionGate(lifetime)
	return tenant.NewService(state.Database(), tenant.Dependencies{
		AdmissionGate: gate,
	}), state.Database(), lifetime
}
