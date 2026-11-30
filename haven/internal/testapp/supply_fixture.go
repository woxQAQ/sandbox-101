package testapp

import (
	"context"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/supply"
)

// GoldenSupplyFixture builds one published golden snapshot and reopens the app
// with a node-configured warm target for it. Warm supply is deployment
// configuration, so the target can only name the snapshot once it exists.
func GoldenSupplyFixture(t *testing.T, target int) (*application.App, *testfixture.ColdRuntime, *testfixture.WorkloadFixture) {
	t.Helper()
	return GoldenSupplyFixtureWithFault(t, target, nil)
}

func GoldenSupplyFixtureWithFault(t *testing.T, target int, fault func(string) error) (*application.App, *testfixture.ColdRuntime, *testfixture.WorkloadFixture) {
	t.Helper()
	service, runtime, guest, _ := SandboxFixtureWithBackend(t, fault, testfixture.RestorableBackend)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	build, err := service.CommandAdmission.Execute(ctx, principal, "build", operation.Intent{
		Action: "build",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
	})
	if err != nil {
		t.Fatalf("fixture golden build failed: %v", err)
	}
	if build.Result.CheckpointID == "" {
		t.Fatalf("build delivered no published snapshot: %+v", build.Result)
	}
	opts := service.Options
	if err = service.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	opts.Initialize = false
	if target > 0 {
		opts.WarmTargets = []supply.WarmTarget{{
			TenantID:   "tenant",
			SnapshotID: build.Result.CheckpointID,
			Target:     target,
		}}
	}
	reopened, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = reopened.Close(context.Background())
	})
	return reopened, runtime, guest
}

// WarmSnapshot returns the tenant's published golden snapshot. Golden fixture
// tests use it as the claim, fork and refill source instead of a template name.
func WarmSnapshot(t *testing.T, service *application.App) string {
	t.Helper()
	var id string
	if err := service.State.Database().QueryRow(
		"SELECT id FROM snapshots WHERE deleted_at IS NULL AND published=1 AND tenant_id='tenant' ORDER BY rowid DESC LIMIT 1",
	).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}
