package workflows_test

import (
	"context"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/sandbox"
)

func TestHavenSandboxOperationAuthorization(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	tenant := authorization.Principal{
		TenantID: "tenant",
	}
	first := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "one", nil, egress.Policy{
		Mode: "none",
	})
	second := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "two", nil, egress.Policy{
		Mode: "none",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	record, err := sandbox.NewCatalog(service.State.Database()).OwnedRecord(ctx, tenant, first.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	token, err := sandbox.DeliverSandboxToken(ctx, service.State.Database(), service.State.Credentials(), record.TenantID, record.ID)
	if err != nil {
		t.Fatal(err)
	}
	scoped, err := service.Authentication.Authenticate(ctx, token)
	if err != nil || scoped.SandboxID != record.ID {
		t.Fatal(scoped, err)
	}
	if _, err = service.OperationMonitor.Get(ctx, scoped, first.ID); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{
		second.ID,
		"missing-operation",
	} {
		if _, err = service.OperationMonitor.Get(ctx, scoped, id); err == nil {
			t.Fatal("sandbox credential discovered foreign operation", id)
		}
		if _, err = service.OperationMonitor.Wait(ctx, scoped, id); err == nil {
			t.Fatal("sandbox credential polled foreign operation", id)
		}
	}
	renewal, err := service.Lifecycle.AdmitRenew(ctx, scoped, "renew", workflow.Intent{
		Action:     "renew",
		SandboxID:  record.ID,
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, scoped, renewal.ID); err != nil {
		t.Fatal("sandbox credential cannot poll its lease operation", err)
	}
	checkpoint, err := service.CommandAdmission.Execute(ctx, tenant, "checkpoint", workflow.Intent{
		Action:    "checkpoint",
		SandboxID: record.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	fork, err := service.CommandAdmission.Execute(ctx, tenant, "fork", workflow.Intent{
		Action:       "fork",
		CheckpointID: checkpoint.Result.CheckpointID,
		Policy: egress.Policy{
			Mode: "none",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Get(ctx, scoped, fork.ID); err == nil {
		t.Fatal("source sandbox credential read fork destination")
	}
	if _, err = service.OperationMonitor.Get(ctx, authorization.Principal{
		TenantID: "other",
	}, first.ID); err == nil {
		t.Fatal("foreign tenant discovered operation")
	}
}
