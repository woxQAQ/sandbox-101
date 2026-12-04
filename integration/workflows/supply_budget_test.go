package workflows_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
)

func TestHavenSupplySlotBudgets(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, budget := range []tenant.SlotBudget{
		{
			Kind:  "sandbox_slot",
			Units: 1,
		},
		{
			Kind:  "build_slot",
			Units: 1,
		},
		{
			Kind:  "sandbox_slot",
			Units: 0,
		},
	} {
		t.Run(fmt.Sprintf("%s-%d", budget.Kind, budget.Units), func(t *testing.T) {
			service, _ := testapp.ColdService(t, nil)
			ctx := context.Background()
			imageManifest, err := image.LoadManifest(ctx, service.State.Database(), testfixture.ColdImage)
			if err != nil {
				t.Fatal(err)
			}
			request := machine.FreshRequest{
				TenantID: "tenant",
				Key:      "supply",
				Image:    testfixture.ColdImage,
				Shape:    testfixture.ColdShape,
			}
			operationRequest := machine.NewProvisionOperationRequest(request, nil)
			operation, err := service.Provisioning.Admit(ctx, sandbox.ProvisionAdmission{
				Request: sandbox.ProvisionRequest{
					TenantID:         "tenant",
					Key:              request.Key,
					OperationRequest: operationRequest,
					Spec: sandbox.ProvisionSpec{
						TenantID: "tenant",
						Image:    testfixture.ColdImage,
						Shape:    testfixture.ColdShape,
					},
					Image: imageManifest,
				},
				Target: &sandbox.ProvisionTarget{
					Budget: &budget,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			source := testutil.AwaitColdWorker(t, service, operation.ID)
			if source.Status != "succeeded" || source.Input.SlotBudget != budget {
				t.Fatal(source)
			}
			var slots int64
			if err = service.State.Database().QueryRow("SELECT SUM(sandbox_slots) FROM quota_resources WHERE tenant_id='tenant'").Scan(&slots); err != nil || slots != budget.Units {
				t.Fatal(slots, err)
			}
			release, err := service.VMReclamation.AdmitRelease(ctx, machine.ReleaseRequest{
				TenantID:  "tenant",
				Key:       "release",
				SandboxID: operation.Result.SandboxID,
			})
			if err != nil {
				t.Fatal(err)
			}
			released := testutil.AwaitColdWorker(t, service, release.ID)
			if released.Status != "succeeded" {
				t.Fatal(released)
			}
			var remaining int
			if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM quota_resources WHERE tenant_id='tenant'").Scan(&remaining); err != nil || remaining != 0 {
				t.Fatal(remaining, err)
			}
		})
	}
}
