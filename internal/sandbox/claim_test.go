package sandbox_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestWarmClaimUnpublishedDuringAdmission(t *testing.T) {
	testutil.ParallelLifecycle(t)
	var faults testfixture.SnapshotFaults
	service, runtime, _ := testapp.GoldenSupplyFixtureWithFault(t, 1, faults.Check)
	ctx := t.Context()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	snapshotID := testapp.WarmSnapshot(t, service)
	db := service.State.Database()
	refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", workflow.Intent{
		Action:     "refill",
		SnapshotID: snapshotID,
	})
	if err != nil {
		t.Fatal(err)
	}
	original, status, err := supply.LoadPoolReservation(ctx, db, refill.ID)
	if err != nil || status != "ready" {
		t.Fatalf("before claim: refill %s status = %q, want ready: %v", refill.ID, status, err)
	}
	usage, err := tenant.CurrentUsage(ctx, db, principal.TenantID)
	if err != nil {
		t.Fatal(err)
	}
	launches := runtime.Count("launch")
	var deleted workflow.State
	faults.Set(func(point string) error {
		if point != "claim_source_verified" {
			return nil
		}
		var err error
		deleted, err = service.Lifecycle.AdmitCheckpointDelete(ctx, principal, "unpublish", workflow.Intent{
			Action:       "checkpoint_delete",
			CheckpointID: snapshotID,
		})
		return err
	})
	accepted, err := service.Sandboxes.AdmitClaim(ctx, principal, "claim", workflow.Intent{
		Action:     "claim",
		SnapshotID: snapshotID,
	})
	if deleted.Status != "succeeded" || deleted.Result.SnapshotID != snapshotID {
		t.Fatalf("checkpoint deletion during claim preflight did not commit: operation %q, claim error %v", deleted.ID, err)
	}
	if !errors.Is(err, errs.ErrNotFound) || accepted.ID != "" {
		t.Fatalf("claim after unpublish: operation %q, error %v, want no operation and not found", accepted.ID, err)
	}
	if id, err := workflow.NewRepository(db).OperationIDByTenantKey(ctx, principal.TenantID, "claim"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("rejected claim has operation %q, want no row: %v", id, err)
	}
	if got, err := tenant.CurrentUsage(ctx, db, principal.TenantID); err != nil || got != usage {
		t.Fatalf("tenant usage after rejection = %+v, want %+v: %v", got, usage, err)
	}
	if got := runtime.Count("launch"); got != launches {
		t.Fatalf("launches after rejection = %d, want %d", got, launches)
	}
	member, status, err := supply.LoadPoolReservation(ctx, db, refill.ID)
	if err != nil || status != "ready" || member != original {
		t.Fatalf("rejected claim changed ready member: status %q, got %+v, want %+v: %v", status, member, original, err)
	}
}

// The published network vocabulary is none/proxy/direct. AdmitClaim rejects the
// retired "relay" spelling rather than aliasing it, and an omitted mode settles
// on proxy so callers that never chose a mode keep the host-proxied path.
func TestHavenClaimNetworkModeVocabulary(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	admit := func(key, mode string) (workflow.State, error) {
		return service.Sandboxes.AdmitClaim(context.Background(), principal, key, workflow.Intent{
			Action:     "claim",
			Image:      testfixture.ColdImage,
			Shape:      testfixture.ColdShape,
			TTLSeconds: 60,
			Policy: types.Policy{
				Mode: mode,
			},
		})
	}
	if _, err := admit("retired-relay", "relay"); !errors.Is(err, errs.ErrInvalid) {
		t.Fatalf("retired relay spelling was not rejected as invalid: %v", err)
	}
	// An empty mode resolves to proxy: the durable settings must record proxy,
	// not the caller's blank sentinel.
	accepted, err := admit("default-mode", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err = service.OperationMonitor.Wait(ctx, principal, accepted.ID); err != nil {
		t.Fatal(err)
	}
	view, err := service.Catalog.Get(ctx, principal, accepted.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Policy.Mode != "proxy" {
		t.Fatalf("default network mode did not settle on proxy: %q", view.Policy.Mode)
	}
}
