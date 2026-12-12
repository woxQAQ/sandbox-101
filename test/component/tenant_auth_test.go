package component_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestSandboxCapabilityIssuedOnClaimAndRevokedOnRelease(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || delivery.Token == "" {
		t.Fatalf("claim sandbox: %+v, %v", delivery, err)
	}

	got, err := cp.App.Authentication.Authenticate(ctx, delivery.Token)
	if err != nil || got != (auth.Principal{
		TenantID:  "tenant",
		SandboxID: delivery.Sandbox.ID,
	}) {
		t.Fatalf("Authenticate(sandbox token) = %+v, %v", got, err)
	}

	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", delivery.Sandbox.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}

	if _, err := cp.App.Authentication.Authenticate(ctx, delivery.Token); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("retired sandbox token returned %v, want auth.ErrUnauthenticated", err)
	}
}

func TestTenantQuotasAggregateAndReclaimAcrossSandboxLifecycle(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	// Create a tight tenant allowing 1 sandbox and 256 MiB storage (one 64 MiB disk + one 192 MiB snapshot).
	if _, err := cp.App.Tenants.PutTenant(ctx, cp.Root, types.Tenant{
		ID:            "tight",
		Token:         "tight-secret-token-0123456789abcdef",
		MaxSandboxes:  1,
		MaxStorageMiB: 256,
	}); err != nil {
		t.Fatal(err)
	}
	tight := auth.Principal{
		TenantID: "tight",
	}

	// Claim 1 sandbox -> consumes 1 slot and 64 MiB storage.
	first, err := cp.App.Sandbox.Claim(ctx, tight, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	usage, err := tenant.CurrentUsage(ctx, cp.DB, "tight")
	if err != nil || usage.Slots != 1 || usage.StorageMiB != 64 {
		t.Fatalf("usage after claim = %+v, %v", usage, err)
	}

	// Second claim hits tenant slot limit.
	if _, err := cp.App.Sandbox.Claim(ctx, tight, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}); !errors.Is(err, tenant.ErrQuotaExceeded) {
		t.Fatalf("second claim returned %v, want tenant.ErrQuotaExceeded", err)
	}

	// Checkpoint consumes disk + mem (64 + 128 = 192 MiB) -> total 256 MiB (fits exactly).
	cpShot, err := cp.App.Sandbox.Checkpoint(ctx, tight, "", first.Sandbox.ID, types.CreateCheckpointRequest{})
	if err != nil {
		t.Fatalf("first checkpoint failed: %v", err)
	}
	usage, err = tenant.CurrentUsage(ctx, cp.DB, "tight")
	if err != nil || usage.Slots != 1 || usage.StorageMiB != 256 {
		t.Fatalf("usage after checkpoint = %+v, %v", usage, err)
	}

	// Second checkpoint exceeds 256 MiB storage limit.
	if _, err := cp.App.Sandbox.Checkpoint(ctx, tight, "", first.Sandbox.ID, types.CreateCheckpointRequest{}); !errors.Is(err, tenant.ErrQuotaExceeded) {
		t.Fatalf("second checkpoint returned %v, want tenant.ErrQuotaExceeded", err)
	}

	// Release sandbox and delete checkpoint -> usage returns to zero and a new claim succeeds.
	if _, err := cp.App.Sandbox.Release(ctx, tight, "", first.Sandbox.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, tight, "", cpShot.ID); err != nil {
		t.Fatal(err)
	}
	usage, err = tenant.CurrentUsage(ctx, cp.DB, "tight")
	if err != nil || usage.Slots != 0 || usage.StorageMiB != 0 {
		t.Fatalf("usage after release & delete = %+v, %v", usage, err)
	}
	if _, err := cp.App.Sandbox.Claim(ctx, tight, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}); err != nil {
		t.Fatalf("claim after quota reclamation failed: %v", err)
	}
}
