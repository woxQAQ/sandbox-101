package supply_test

import (
	"testing"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/supply"
)

func TestStaleReservationCannotSelectReadySlot(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _ := testapp.GoldenSupplyFixture(t, 1)
	ctx := t.Context()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", workflow.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := service.State.Database().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	reservation, status, err := supply.LoadPoolReservationInTx(ctx, tx, refill.ID)
	if err != nil || status != "ready" {
		t.Fatalf("refill reservation status = %q, want ready: %v", status, err)
	}
	reservation.Instance = "previous-instance"
	if err := supply.SelectWarm(ctx, tx, refill.ID, reservation); err == nil {
		t.Fatal("selected the ready member with a stale instance")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	claimed, err := service.CommandAdmission.Execute(ctx, principal, "claim", workflow.Intent{
		Action:     "claim",
		SnapshotID: testapp.WarmSnapshot(t, service),
	})
	if err != nil || claimed.Result.VMID != refill.Result.VMID {
		t.Fatalf("claim after stale selection returned VM %q, want %q: %v", claimed.Result.VMID, refill.Result.VMID, err)
	}
}
