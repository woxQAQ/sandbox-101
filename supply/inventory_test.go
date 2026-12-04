package supply_test

import (
	"testing"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/supply"
	"github.com/woxQAQ/haven/types"
)

func TestWarmInventoryIsolatesPoolTuples(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	ctx := t.Context()
	owner := authorization.Principal{
		TenantID: "tenant:team",
	}
	_, err := service.Tenants.PutTenant(ctx, authorization.Principal{
		Root: true,
	}, types.Tenant{
		ID:            owner.TenantID,
		Token:         "fixture-team-token",
		MaxSandboxes:  10,
		MaxStorageMiB: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	build, err := service.CommandAdmission.Execute(ctx, owner, "build", workflow.Intent{
		Action: "build",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := build.Result.SnapshotID
	service = testapp.ReopenWithWarmTargets(t, service, []supply.WarmTarget{
		{
			TenantID:   owner.TenantID,
			SnapshotID: snapshot,
			Target:     1,
		},
	})
	if _, err := service.CommandAdmission.Execute(ctx, owner, "refill", workflow.Intent{
		Action:     "refill",
		SnapshotID: snapshot,
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		tenant   string
		snapshot string
		want     int64
	}{
		{owner.TenantID, snapshot, 1},
		{"tenant", "team:" + snapshot, 0},
	} {
		got, err := (supply.ResourceUsage{}).PoolSnapshotUsers(ctx, service.State.Database(), tc.tenant, tc.snapshot)
		if err != nil || got != tc.want {
			t.Errorf("PoolSnapshotUsers(%q, %q) = %d, %v, want %d", tc.tenant, tc.snapshot, got, err, tc.want)
		}
	}
}
