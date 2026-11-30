package sandbox_test

import (
	"context"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/types"
)

func TestHavenRestorePeakQuotaPreservesIntegerBoundary(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, request, prior := testapp.TargetSetup(t)
	ctx := context.Background()
	var charged int64
	if err := service.State.Database().QueryRowContext(ctx, "SELECT SUM(storage_mib) FROM quota_resources WHERE deleted_at IS NULL AND tenant_id=?", request.TenantID).Scan(&charged); err != nil {
		t.Fatal(err)
	}
	// An independently retained charge places the tenant one unit above the
	// exact integer range of float64. Admission must retain that last unit.
	const total int64 = 1<<53 + 1
	if err := quota.AddCost(ctx, service.State.Database(), quota.Cost{
		CostIdentity: quota.CostIdentity{
			TenantID:        request.TenantID,
			Kind:            "pending_storage",
			Key:             "fixture-peak-charge",
			SourceOperation: prior.OperationID,
		},
		StorageMiB: total - charged,
	}); err != nil {
		t.Fatal(err)
	}
	root := authorization.Principal{
		Root:     true,
		TenantID: "root",
	}
	tenant := types.Tenant{
		ID:            request.TenantID,
		Token:         "unused-quota-boundary-fixture",
		MaxSandboxes:  16,
		MaxStorageMiB: total + prior.Input.Resource.Config.Shape.DiskMiB - 1,
	}
	if _, err := service.Tenants.PutTenant(ctx, root, tenant); err != nil {
		t.Fatal(err)
	}
	accepted, err := service.Provisioning.AdmitRestore(ctx, request)
	if err == nil || !strings.Contains(err.Error(), "restore tenant peak quota exhausted") || accepted.ID != "" {
		t.Fatal("restore rounded away retained storage", accepted, err)
	}
	var operations, generations int
	if err = service.State.Database().QueryRowContext(ctx, "SELECT (SELECT COUNT(*) FROM operations WHERE scope_kind='tenant' AND scope_id=? AND idem_key=?),(SELECT COUNT(*) FROM vm_generations WHERE vm_id=?)", request.TenantID, request.Key, prior.Candidate).Scan(&operations, &generations); err != nil || operations != 0 || generations != 1 {
		t.Fatal("rejected quota admission changed generation custody", operations, generations, err)
	}
	tenant.MaxStorageMiB++
	if _, err = service.Tenants.PutTenant(ctx, root, tenant); err != nil {
		t.Fatal(err)
	}
	accepted, err = service.Provisioning.AdmitRestore(ctx, request)
	if err != nil {
		t.Fatal("exact quota boundary was rejected", err)
	}
	if step := testutil.AwaitColdWorker(t, service, accepted.ID); step.Status != "succeeded" {
		t.Fatal("accepted restore failed", step.State)
	}
}
