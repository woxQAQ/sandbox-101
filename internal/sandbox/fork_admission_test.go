package sandbox_test

import (
	"context"
	"errors"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenForkRequiresExactlyOneSource(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	ctx := t.Context()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", workflow.Intent{
		Action:    "checkpoint",
		SandboxID: claim.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	type totals struct {
		operations int64
		slots      int64
		storage    int64
	}
	readTotals := func() totals {
		t.Helper()
		var got totals
		const query = `SELECT (SELECT COUNT(*) FROM operations), SUM(sandbox_slots), SUM(storage_mib) FROM quota_resources`
		if err := service.State.Database().QueryRowContext(ctx, query).Scan(&got.operations, &got.slots, &got.storage); err != nil {
			t.Fatal(err)
		}
		return got
	}
	before := readTotals()
	for _, command := range []workflow.Intent{
		{
			Action: "fork",
		},
		{
			Action:       "fork",
			SandboxID:    claim.Result.SandboxID,
			CheckpointID: checkpoint.Result.CheckpointID,
		},
	} {
		accepted, err := service.CommandAdmission.Submit(ctx, principal, "invalid-source", command)
		if !errors.Is(err, errs.ErrInvalid) || accepted.ID != "" {
			t.Fatalf("invalid fork sources yielded operation %q, error %v", accepted.ID, err)
		}
		if after := readTotals(); after != before {
			t.Fatalf("rejected fork changed operations or quota: before %+v, after %+v", before, after)
		}
	}
}

func TestHavenForkRetainsForecastOnDamagedSnapshotProof(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	ctx := t.Context()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", workflow.Intent{
		Action:    "checkpoint",
		SandboxID: source.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	faults.Set(func(point string) error {
		if point == "fork_admitted" {
			return errs.ErrInterrupted
		}
		return nil
	})
	batch, err := service.Forks.AdmitFork(ctx, principal, "batch", workflow.Intent{
		Action:       "fork",
		CheckpointID: checkpoint.Result.CheckpointID,
		Count:        2,
	})
	if !errors.Is(err, errs.ErrInterrupted) || batch.ID == "" {
		t.Fatal(batch, err)
	}
	db := service.State.Database()
	hostBefore, err := store.HostUsage(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	tenantBefore, err := tenant.TenantUsage(ctx, db, principal.TenantID)
	if err != nil {
		t.Fatal(err)
	}
	result, err := db.ExecContext(ctx, `UPDATE snapshots SET manifest_hash='damaged' WHERE id=?`, batch.Result.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	if handled, err := service.Forks.Resume(batch.ID); !handled || !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatal("fork accepted a damaged catalog proof", handled, err)
	}
	group, err := sandbox.LoadFork(ctx, db, batch.ID)
	if err != nil || group.State.Phase != "captured" || group.State.Batch != nil || group.State.Error != "" {
		t.Fatal("proof error changed the fork", group.State, err)
	}
	if host, err := store.HostUsage(ctx, db); err != nil || host != hostBefore {
		t.Fatal("proof error changed host forecast", host, hostBefore, err)
	}
	if tenantUsage, err := tenant.TenantUsage(ctx, db, principal.TenantID); err != nil || tenantUsage != tenantBefore {
		t.Fatal("proof error changed tenant charges", tenantUsage, tenantBefore, err)
	}
	if runtime.Count("launch") != 1 {
		t.Fatal("proof error dispatched a branch")
	}
}

func TestHavenForkBatchAdmissionIsAtomic(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	if _, err := service.Tenants.PutTenant(context.Background(), auth.Principal{
		Root: true,
	}, types.Tenant{
		ID:            "tenant",
		Token:         "quota-test-token",
		MaxSandboxes:  2,
		MaxStorageMiB: 4096,
	}); err != nil {
		t.Fatal(err)
	}
	var before int
	if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM operations").Scan(&before); err != nil {
		t.Fatal(err)
	}
	acceptedOperation, err := service.Forks.AdmitFork(context.Background(), principal, "too-many", workflow.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     2,
	})
	if !errors.Is(err, errs.ErrExhausted) || acceptedOperation.ID != "" {
		t.Fatal(acceptedOperation, err)
	}
	var after, slots int
	if err := service.State.Database().QueryRow("SELECT (SELECT COUNT(*) FROM operations),(SELECT SUM(sandbox_slots) FROM quota_resources)").Scan(&after, &slots); err != nil || after != before || slots != 1 || runtime.Count("capture") != 0 || runtime.Count("launch") != 1 {
		t.Fatal("rejected batch left intent or launched effects", after, before, slots, err)
	}
}
