package quota_test

import (
	"testing"

	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
)

func TestRetiredCostKeyCanBeChargedAgain(t *testing.T) {
	state := testfixture.OpenState(t)
	db := state.Database()
	ctx := t.Context()
	cost := quota.Cost{
		CostIdentity: quota.CostIdentity{
			TenantID: "tenant",
			Kind:     "snapshot",
			Key:      "snapshot-id",
		},
		StorageMiB: 32,
	}
	for _, id := range []string{
		"first",
		"second",
	} {
		if err := operation.New(db).RecordAdmission(ctx, operation.Admission{
			ID:        id,
			ScopeKind: "tenant",
			ScopeID:   cost.TenantID,
			Key:       id,
			Status:    "pending",
			Request: operation.Request{
				Action: "snapshot",
				Resource: &operation.ResourceRequest{
					TenantID: cost.TenantID,
					Key:      id,
				},
			},
		}); err != nil {
			t.Fatal(err)
		}
		cost.SourceOperation = id
		if err := quota.AddCost(ctx, db, cost); err != nil {
			t.Fatal(err)
		}
		// A retired key must not be charged a third time before its successor
		// is retired in turn: the current row is unique per identity.
		if err := quota.AddCost(ctx, db, cost); err == nil {
			t.Fatal("charged the same current cost twice")
		}
		usage, err := quota.TenantUsage(ctx, db, cost.TenantID)
		if err != nil || usage.StorageMiB != cost.StorageMiB {
			t.Fatalf("charged usage for %s: %+v, %v", id, usage, err)
		}
		if err := quota.RetireMatchingCost(ctx, db, cost); err != nil {
			t.Fatal(err)
		}
		if err := quota.RetireMatchingCost(ctx, db, cost); err == nil {
			t.Fatal("retired the same charge twice")
		}
		if usage, err = quota.TenantUsage(ctx, db, cost.TenantID); err != nil || usage.StorageMiB != 0 {
			t.Fatalf("retirement left usage for %s: %+v, %v", id, usage, err)
		}
	}
	var charges int
	if err := db.QueryRowContext(ctx, `SELECT count(DISTINCT source_operation_id) FROM quota_resources WHERE resource_key=? AND deleted_at IS NOT NULL`, cost.Key).Scan(&charges); err != nil || charges != 2 {
		t.Fatalf("retained charge history: charges=%d err=%v", charges, err)
	}
}
