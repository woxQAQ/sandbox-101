package sandbox_test

import (
	"errors"
	"testing"

	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/supply"
)

func TestClaimReplayRequiresRecordedCommandMAC(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime := testapp.ColdService(t, func(point string) error {
		if point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	})
	ctx := t.Context()
	request := machine.FreshRequest{
		TenantID:   "tenant",
		TemplateID: "cold",
		Key:        "bare-provision",
	}
	bare, err := service.Provisioning.AdmitCold(ctx, request)
	if !errors.Is(err, errs.ErrInterrupted) || bare.ID == "" {
		t.Fatalf("expected a committed bare provision, got %v, %v", bare, err)
	}
	// Even an exact match on the frozen resource request cannot establish
	// the credential identity needed to attach secrets to a claim.
	replayed, err := service.Provisioning.Admit(ctx, sandbox.ProvisionAdmission{
		Request: supply.ProvisionRequest{
			TenantID:         request.TenantID,
			Key:              request.Key,
			OperationRequest: machine.NewProvisionOperationRequest(request, nil),
		},
		Claim: &sandbox.ClaimAdmission{
			MAC: "fixture-claim-mac",
			PreparedCommand: sandbox.PreparedCommand{
				Secrets: map[string]egress.Secret{
					"TOKEN": {
						Value: "fixture-value",
					},
				},
			},
		},
	})
	if err == nil || replayed.ID != "" || len(service.Ephemeral.OperationSecrets(bare.ID)) != 0 {
		t.Fatalf("claim replay accepted credentials without a command MAC: id=%q, err=%v", replayed.ID, err)
	}
	replayed, err = service.Provisioning.AdmitCold(ctx, request)
	if err != nil || replayed.ID != bare.ID {
		t.Fatalf("bare replay failed: id=%q, err=%v", replayed.ID, err)
	}
	if step := testutil.AwaitColdWorker(t, service, bare.ID); step.Status != "succeeded" || runtime.Count("launch") != 1 {
		t.Fatalf("bare replay ended in %s with %d launches", step.Status, runtime.Count("launch"))
	}
}
