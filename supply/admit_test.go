package supply_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	loomtypes "github.com/woxQAQ/haven/loom/types"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/types"
)

func TestRefillRetryIdentity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	app, _, _ := testapp.GoldenSupplyFixture(t, 1)
	ctx := t.Context()
	tenant := authorization.Principal{
		TenantID: "tenant",
	}
	hostOnly := false
	descriptor := types.EnvVar{
		Guest: &hostOnly,
		Inject: &types.Injection{
			Header: "X-API-Key",
			Hosts: []string{
				"example.test",
			},
		},
	}
	version, err := app.State.Credentials().WriteSecretVersion(tenant.TenantID, map[string]string{
		"API_KEY": "fixture-stored",
	})
	if err != nil {
		t.Fatal(err)
	}
	refill := operation.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, app),
		Env: map[string]types.EnvVar{
			"API_KEY": descriptor,
		},
		CredentialsVersion: version,
	}
	inline := refill
	descriptor.Value = "fixture-inline"
	inline.Env = map[string]types.EnvVar{
		"API_KEY": descriptor,
	}
	if rejected, err := app.Supply.AdmitRefill(ctx, tenant, "refill", inline); !errors.Is(err, errs.ErrInvalid) || rejected.ID != "" {
		t.Fatalf("first inline refill returned %q, %v", rejected.ID, err)
	}
	if _, err := operation.New(app.State.Database()).OperationIDByTenantKey(ctx, tenant.TenantID, "refill"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("lookup after rejection returned %v, want no row", err)
	}
	accepted, err := app.CommandAdmission.Execute(ctx, tenant, "refill", refill)
	if err != nil || accepted.Result.VMID == "" {
		t.Fatalf("refill failed to deliver a warm VM: %v", err)
	}
	if replay, err := app.Supply.AdmitRefill(ctx, tenant, "refill", refill); err != nil || replay.ID != accepted.ID || replay.Result.VMID != accepted.Result.VMID {
		t.Fatalf("refill replay returned operation %q, VM %q, err %v", replay.ID, replay.Result.VMID, err)
	}
	if _, err := app.Supply.AdmitRefill(ctx, tenant, "refill", inline); !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("changed refill returned %v, want conflict", err)
	}
}

func TestRefillRechecksPublicationBeforeQuotaAdmission(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx := t.Context()
	app, runtime, _ := testapp.GoldenSupplyFixture(t, 1)
	tenant := authorization.Principal{
		TenantID: "tenant",
	}
	snapshotID := testapp.WarmSnapshot(t, app)
	backend := &refillPreflightBackend{
		Backend: app.Options.Backend,
	}
	app = testapp.ReopenCloneService(t, app, backend)
	db := app.State.Database()
	if _, err := db.ExecContext(ctx, "UPDATE tenants SET max_storage_mib=0 WHERE id=?", tenant.TenantID); err != nil {
		t.Fatal(err)
	}
	backend.afterValidation = func() error {
		_, err := app.Lifecycle.AdmitCheckpointDelete(ctx, tenant, "unpublish", operation.Intent{
			Action:       "checkpoint_delete",
			CheckpointID: snapshotID,
		})
		return err
	}
	launches := runtime.Count("launch")
	refill, err := app.Supply.AdmitRefill(ctx, tenant, "refill", operation.Intent{
		Action:     "refill",
		SnapshotID: snapshotID,
	})
	if !errors.Is(err, errs.ErrNotFound) || refill.ID != "" {
		t.Fatalf("refill after unpublication = %q, %v; want no operation and not found", refill.ID, err)
	}
	if id, err := operation.New(db).OperationIDByTenantKey(ctx, tenant.TenantID, "refill"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unexpected refill history: %q, %v", id, err)
	}
	if got := runtime.Count("launch"); got != launches {
		t.Fatalf("launches = %d, want %d", got, launches)
	}
}

func TestRootBuildPublishesForTenantAndProtectsOperation(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	ctx := t.Context()
	tenant := authorization.Principal{
		TenantID: "tenant",
	}
	root := authorization.Principal{
		Root:     true,
		TenantID: tenant.TenantID,
	}
	build := operation.Intent{
		Action: "build",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
	}
	published, err := service.CommandAdmission.Execute(ctx, root, "build", build)
	if err != nil {
		t.Fatal(err)
	}
	snapshotID := published.Result.SnapshotID
	if snapshotID == "" {
		t.Fatal("root build returned no snapshot")
	}
	replay, err := service.Supply.AdmitBuild(ctx, root, "build", build)
	if err != nil || replay.Status != "succeeded" || replay.ID != published.ID || replay.Result.SnapshotID != snapshotID {
		t.Fatalf("root replay returned operation %q (%s), snapshot %q, err %v", replay.ID, replay.Status, replay.Result.SnapshotID, err)
	}
	if _, err := service.OperationMonitor.Get(ctx, tenant, published.ID); !errors.Is(err, errs.ErrNotFound) {
		t.Fatalf("tenant read of root operation returned %v", err)
	}
	if _, err := service.Supply.AdmitBuild(ctx, tenant, "build", build); !errors.Is(err, errs.ErrNotFound) {
		t.Fatalf("tenant replay of root operation returned %v", err)
	}
	claim := operation.Intent{
		Action:     "claim",
		SnapshotID: snapshotID,
	}
	if _, err := service.CommandAdmission.Execute(ctx, tenant, "owner-claim", claim); err != nil {
		t.Fatalf("owner could not claim root-built snapshot: %v", err)
	}
}

func TestClaimRejectsBuildSnapshotWithChangedCapture(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	ctx := t.Context()
	tenant := authorization.Principal{
		TenantID: "tenant",
	}
	build, err := service.CommandAdmission.Execute(ctx, tenant, "build", operation.Intent{
		Action: "build",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshotID := build.Result.SnapshotID
	// Point the published snapshot at its parent build instead of the capture child.
	if _, err := service.State.Database().ExecContext(ctx, "UPDATE snapshots SET capture_operation_id=? WHERE id=?", build.ID, snapshotID); err != nil {
		t.Fatal(err)
	}
	launches := runtime.Count("launch")
	claim := operation.Intent{
		Action:     "claim",
		SnapshotID: snapshotID,
	}
	accepted, err := service.Sandboxes.AdmitClaim(ctx, tenant, "changed-capture", claim)
	if !errors.Is(err, errs.ErrManualRecovery) || accepted.ID != "" {
		t.Fatalf("claim with changed capture returned operation %q, err %v", accepted.ID, err)
	}
	if runtime.Count("launch") != launches {
		t.Fatal("claim launched a VM using a changed capture")
	}
}

type refillPreflightBackend struct {
	loomtypes.Backend

	afterValidation func() error
}

func (b *refillPreflightBackend) ValidateHostConfig(ctx context.Context, config loomtypes.Config) error {
	if err := b.Backend.ValidateHostConfig(ctx, config); err != nil {
		return err
	}
	if b.afterValidation != nil {
		return b.afterValidation()
	}
	return nil
}
