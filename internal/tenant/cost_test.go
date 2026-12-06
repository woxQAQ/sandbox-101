package tenant_test

import (
	"testing"

	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestRetiredCostKeyCanBeChargedAgain(t *testing.T) {
	state := testfixture.OpenState(t)
	db := state.Database()
	ctx := t.Context()
	cost := tenant.Cost{
		CostIdentity: tenant.CostIdentity{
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
		if err := workflow.NewRepository(db).RecordAdmission(ctx, workflow.Admission{
			ID:        id,
			ScopeKind: "tenant",
			ScopeID:   cost.TenantID,
			Key:       id,
			Request: workflow.Request{
				Action: "snapshot",
				Resource: &workflow.ResourceRequest{
					TenantID: cost.TenantID,
					Key:      id,
				},
			},
		}); err != nil {
			t.Fatal(err)
		}
		cost.SourceOperation = id
		if err := tenant.AddCost(ctx, db, cost); err != nil {
			t.Fatal(err)
		}
		// A retired key must not be charged a third time before its successor
		// is retired in turn: the current row is unique per identity.
		if err := tenant.AddCost(ctx, db, cost); err == nil {
			t.Fatal("charged the same current cost twice")
		}
		usage, err := tenant.CurrentUsage(ctx, db, cost.TenantID)
		if err != nil || usage.StorageMiB != cost.StorageMiB {
			t.Fatalf("charged usage for %s: %+v, %v", id, usage, err)
		}
		if err := tenant.RetireMatchingCost(ctx, db, cost); err != nil {
			t.Fatal(err)
		}
		if err := tenant.RetireMatchingCost(ctx, db, cost); err == nil {
			t.Fatal("retired the same charge twice")
		}
		usage, err = tenant.CurrentUsage(ctx, db, cost.TenantID)
		if err != nil || usage.StorageMiB != 0 {
			t.Fatalf("retired usage for %s: %+v, %v", id, usage, err)
		}
	}
}
