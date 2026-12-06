package workflows_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/api"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/sdk"
	"github.com/woxQAQ/haven/types"
)

func TestHavenPublicTerminalHistorySurvivesChangesAndReopen(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, backend, guest, _ := testapp.SandboxFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	acceptedRecord := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "public-claim", nil, types.Policy{
		Mode: "none",
	})
	original, err := service.OperationViews.Get(ctx, principal, acceptedRecord.ID)
	if err != nil {
		t.Fatal(err)
	}
	if original.Result.Sandbox == nil || original.CreatedAt.IsZero() || original.FinishedAt.IsZero() || original.Result.Sandbox.CreatedAt.IsZero() || original.Result.Sandbox.Epoch == "" {
		t.Fatal("public completion lacks delivery metadata", original)
	}
	token := original.Result.Tokens[acceptedRecord.Result.SandboxID]
	if token == "" {
		t.Fatal("successful delivery lacks sandbox capability")
	}
	frozen := workflow.Encode(original)
	var releaseID string
	for _, command := range []workflow.Intent{
		{
			Action:    "configure",
			SandboxID: acceptedRecord.Result.SandboxID,
			Env: map[string]string{
				"VISIBLE": "new-policy",
			},
			Policy: types.Policy{
				Mode: "none",
			},
		},
		{
			Action:     "renew",
			SandboxID:  acceptedRecord.Result.SandboxID,
			TTLSeconds: 120,
		},
		{
			Action:    "release",
			SandboxID: acceptedRecord.Result.SandboxID,
		},
	} {
		changed, changeErr := service.CommandAdmission.Execute(ctx, principal, "public-"+command.Action, command)
		if changeErr != nil {
			t.Fatal(command.Action, changeErr)
		}
		if command.Action == "release" {
			releaseID = changed.ID
		}
		current, err := service.OperationViews.Get(ctx, principal, acceptedRecord.ID)
		if err != nil || !bytes.Equal(frozen, workflow.Encode(current)) {
			t.Fatal("later workflow changed historical delivery", current, err)
		}
	}
	if _, err = service.Authentication.Authenticate(ctx, token); err == nil {
		t.Fatal("terminated capability grants ordinary API access")
	}
	retired, err := service.Authentication.AuthenticateOperation(ctx, token)
	if err != nil || retired.SandboxID != acceptedRecord.Result.SandboxID {
		t.Fatal(retired, err)
	}
	if _, err = service.OperationViews.Get(ctx, retired, acceptedRecord.ID); err == nil {
		t.Fatal("retired capability read a tenant-only claim")
	}
	if view, err := service.OperationViews.Get(ctx, retired, releaseID); err != nil || view.Result.Tokens != nil {
		t.Fatal("retired capability cannot read its release without minting new tokens", view, err)
	}
	if _, err = service.OperationViews.Get(ctx, auth.Principal{
		TenantID: "other",
	}, acceptedRecord.ID); err == nil {
		t.Fatal("foreign operation visible")
	}
	directory := service.State.Directory()
	if err = service.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := application.Open(application.Options{
		StateDir:     directory,
		Backend:      backend,
		Guest:        guest,
		MaxMemoryMiB: 8192,
		MaxVCPUs:     64,
		SafetyBytes:  1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = reopened.Close(context.Background())
	})
	current, err := reopened.OperationViews.Get(ctx, principal, acceptedRecord.ID)
	if err != nil || !bytes.Equal(frozen, workflow.Encode(current)) {
		t.Fatal("reopen recomputed terminal result", current, err)
	}
}

func TestHavenRenewRollsBackWithoutSandboxDelivery(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	ctx := t.Context()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, types.Policy{
		Mode: "none",
	})
	id := claim.Result.SandboxID
	before, err := service.Catalog.Get(ctx, principal, id)
	if err != nil {
		t.Fatal(err)
	}
	db := service.State.Database()
	if _, err = db.Exec(`CREATE TRIGGER lose_settings AFTER UPDATE OF settings ON sandboxes
		WHEN NEW.settings IS NOT NULL BEGIN
			UPDATE sandboxes SET settings=NULL, settings_generation=NULL WHERE id=NEW.id;
		END`); err != nil {
		t.Fatal(err)
	}
	command := workflow.Intent{
		Action:     "renew",
		SandboxID:  id,
		TTLSeconds: 120,
	}
	if _, err = service.CommandAdmission.Execute(ctx, principal, "renew", command); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("renew with missing settings returned %v, want sql.ErrNoRows", err)
	}
	after, err := service.Catalog.Get(ctx, principal, id)
	if err != nil || !after.Deadline.Equal(before.Deadline) {
		t.Fatal("failed projection did not roll back the lease", after, err)
	}
	if _, err = db.Exec(`DROP TRIGGER lose_settings`); err != nil {
		t.Fatal(err)
	}
	retried, err := service.CommandAdmission.Execute(ctx, principal, "renew", command)
	if err != nil {
		t.Fatal(err)
	}
	published, err := service.OperationViews.Get(ctx, principal, retried.ID)
	if err != nil || published.Result.Sandbox == nil || published.Result.Sandbox.TTLSeconds != 120 {
		t.Fatal("retry did not publish the renewed lease", published, err)
	}
}

func TestHavenPublicPublicationFailureKeepsConfigurationFenced(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, proxy := testapp.SandboxFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	acceptedRecord := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim-before-publication-fault", nil, types.Policy{
		Mode: "proxy",
	})
	if _, err := service.State.Database().Exec(`CREATE TRIGGER reject_public_delivery BEFORE UPDATE OF publication ON operations WHEN NEW.publication IS NOT NULL BEGIN SELECT RAISE(ABORT,'publication blocked'); END`); err != nil {
		t.Fatal(err)
	}
	configure, err := service.Sandboxes.AdmitConfigure(ctx, principal, "configure-publication-fault", workflow.Intent{
		Action:    "configure",
		SandboxID: acceptedRecord.Result.SandboxID,
		Policy: types.Policy{
			Mode: "proxy",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, configure.ID); err == nil {
		t.Fatal("publication fault returned success")
	}
	if _, err = service.Dataplane.AdmitData(ctx, principal, acceptedRecord.Result.SandboxID); err == nil {
		t.Fatal("failed public completion reopened data")
	}
	proxy.Mu.Lock()
	bound := len(proxy.Binds)
	proxy.Mu.Unlock()
	if bound != 0 {
		t.Fatal("new proxy survived rejected public completion")
	}
	repository := workflow.NewRepository(service.State.Database())
	status, _, err := repository.StatusAndResult(ctx, configure.ID)
	if err != nil || workflow.IsTerminal(status) {
		t.Fatal("terminal result committed without public delivery", status, err)
	}
	createdAt, finishedAt, err := repository.Times(ctx, configure.ID)
	if err != nil || createdAt.IsZero() || !finishedAt.IsZero() {
		t.Fatal("rejected publication changed the operation clock", createdAt, finishedAt, err)
	}
	if _, err = service.State.Database().Exec("DROP TRIGGER reject_public_delivery"); err != nil {
		t.Fatal(err)
	}
	repaired, err := service.CommandAdmission.Execute(ctx, principal, "configure-after-publication-fault", workflow.Intent{
		Action:    "configure",
		SandboxID: acceptedRecord.Result.SandboxID,
		Policy: types.Policy{
			Mode: "proxy",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	view, err := service.OperationViews.Get(ctx, principal, repaired.ID)
	if err != nil || view.Status != "succeeded" {
		t.Fatal(view, err)
	}
	if err = service.Reconcile.ResumePending(); err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, configure.ID); err == nil {
		t.Fatal("superseded intent returned success")
	}
	old, err := service.OperationViews.Get(ctx, principal, configure.ID)
	if err != nil || old.Status != "failed" || old.Step != "failed" || old.Error != nil || !old.CreatedAt.Equal(createdAt) || old.FinishedAt.IsZero() {
		t.Fatal("superseded failure was not frozen", old, err)
	}
}

func TestHavenPlainFailureKeepsDiagnosticOutsideFrozenResultAndHTTP(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, guest, _ := testapp.SandboxFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const tenantToken = "plain-failure-token"
	if _, err := service.Tenants.PutTenant(ctx, auth.Principal{
		Root:     true,
		TenantID: "root",
	}, types.Tenant{
		ID:            "tenant",
		Token:         tenantToken,
		MaxSandboxes:  2,
		MaxStorageMiB: 256,
	}); err != nil {
		t.Fatal(err)
	}
	privatePath := filepath.Join(t.TempDir(), "private-host-input")
	_, missing := os.ReadFile(privatePath)
	if !errors.Is(missing, os.ErrNotExist) {
		t.Fatal(missing)
	}
	guest.Before = func(name string, _ loomtypes.Resource) error {
		if name == "activate" {
			return fmt.Errorf("%s: %w", errs.ErrExhausted.Error(), missing)
		}
		return nil
	}
	server := httptest.NewServer(api.New(api.Services{
		Authentication:   service.Authentication,
		Catalog:          service.Catalog,
		OperationMonitor: service.OperationMonitor,
		OperationViews:   service.OperationViews,
		CommandAdmission: service.CommandAdmission,
	}))
	defer server.Close()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	command := []byte(fmt.Sprintf(`{"image":%q,"shape":{"vcpus":1,"memory_mib":128,"disk_mib":64},"policy":{"mode":"none"}}`, testfixture.ColdImage))
	payload := controlHTTP(t, server.URL, contractRequest{
		Method: "POST",
		Path:   "/v1/sandboxes",
		Token:  tenantToken,
		Key:    "plain-host-failure",
		Body:   command,
		Prefer: "respond-async",
	}, http.StatusAccepted)
	var accepted types.Operation
	if err := json.Unmarshal(payload, &accepted); err != nil {
		t.Fatal(err)
	}
	if _, err := service.OperationMonitor.Wait(ctx, principal, accepted.ID); err == nil {
		t.Fatal("host failure unexpectedly succeeded")
	}
	testutil.WaitFixtureWorker(t, service, accepted.ID)
	diagnostic := service.Workers.State(accepted.ID).Err
	if !errors.Is(diagnostic, os.ErrNotExist) || !strings.Contains(diagnostic.Error(), privatePath) {
		t.Fatal("private diagnostic lost its original context", diagnostic)
	}
	client := sdk.New(server.URL, tenantToken)
	httpView, err := client.Operation(ctx, accepted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if httpView.Status != "failed" || httpView.Error == nil || httpView.Error.Code != types.CodeInternal {
		t.Fatal("HTTP failure was not formatted at the boundary", httpView)
	}
	internal, err := service.OperationViews.Get(ctx, principal, accepted.ID)
	if err != nil || internal.Status != "failed" || internal.Error != nil || strings.Contains(string(workflow.Encode(internal)), privatePath) {
		t.Fatal("business publication retained an HTTP error or leaked private diagnostic", internal, err)
	}
	if internal.Result.Sandbox == nil || internal.Result.Sandbox.State != "provisioning" {
		t.Fatal("failed activation published unexpected sandbox state", internal.Result.Sandbox)
	}
	var persisted []byte
	for attempt := range 2 {
		retryPayload := controlHTTP(t, server.URL, contractRequest{
			Method: "POST",
			Path:   "/v1/sandboxes",
			Token:  tenantToken,
			Key:    "plain-host-failure",
			Body:   command,
		}, http.StatusInternalServerError)
		var failure types.APIError
		if err = json.Unmarshal(retryPayload, &failure); err != nil || !reflect.DeepEqual(&failure, httpView.Error) {
			t.Fatal("synchronous retry changed the failure", failure, err)
		}
		opPayload := controlHTTP(t, server.URL, contractRequest{
			Method: "GET",
			Path:   "/v1/operations/" + accepted.ID,
			Token:  tenantToken,
		}, http.StatusOK)
		if bytes.Contains(opPayload, []byte(privatePath)) || bytes.Contains(opPayload, []byte("private-host-input")) {
			t.Fatal("HTTP operation leaked a private diagnostic")
		}
		if attempt == 0 {
			persisted = opPayload
		} else if !bytes.Equal(persisted, opPayload) {
			t.Fatal("retry changed the completed operation response")
		}
	}
	var retainedSlots, retainedVMs int
	if err = service.State.Database().QueryRowContext(
		ctx,
		"SELECT (SELECT COALESCE(SUM(sandbox_slots),0) FROM quota_resources WHERE tenant_id='tenant'),(SELECT COUNT(*) FROM vms)",
	).Scan(&retainedSlots, &retainedVMs); err != nil || retainedSlots != 1 || retainedVMs != 1 {
		t.Fatal("failed activation lost retained sandbox responsibility before release", retainedSlots, retainedVMs, err)
	}
	reopened := testapp.ReopenCloneService(t, service, service.Options.Backend)
	replayed, err := reopened.OperationViews.Get(ctx, principal, accepted.ID)
	if err != nil || !reflect.DeepEqual(replayed, internal) {
		t.Fatal("restart changed the frozen public failure", replayed, err)
	}
}

func TestHavenSandboxOperationAuthorization(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	tenant := auth.Principal{
		TenantID: "tenant",
	}
	first := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "one", nil, types.Policy{
		Mode: "none",
	})
	second := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "two", nil, types.Policy{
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
	ownOp, err := service.OperationMonitor.Get(ctx, scoped, first.ID)
	if err != nil || ownOp.ID != first.ID || ownOp.Status != "succeeded" {
		t.Fatalf("scoped Get(own) returned %+v, %v", ownOp, err)
	}
	for _, id := range []string{
		second.ID,
		"missing-operation",
	} {
		if _, err = service.OperationMonitor.Get(ctx, scoped, id); !errors.Is(err, errs.ErrNotFound) && !errors.Is(err, errs.ErrNotVisible) {
			t.Fatalf("sandbox credential Get(%q) returned %v, want ErrNotFound/ErrNotVisible", id, err)
		}
		if _, err = service.OperationMonitor.Wait(ctx, scoped, id); !errors.Is(err, errs.ErrNotFound) && !errors.Is(err, errs.ErrNotVisible) {
			t.Fatalf("sandbox credential Wait(%q) returned %v, want ErrNotFound/ErrNotVisible", id, err)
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
	renewedOp, err := service.OperationMonitor.Wait(ctx, scoped, renewal.ID)
	if err != nil || renewedOp.ID != renewal.ID || renewedOp.Status != "succeeded" {
		t.Fatalf("sandbox credential cannot poll its lease operation: %+v, %v", renewedOp, err)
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
		Policy: types.Policy{
			Mode: "none",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Get(ctx, scoped, fork.ID); !errors.Is(err, errs.ErrNotFound) && !errors.Is(err, errs.ErrNotVisible) {
		t.Fatalf("source sandbox credential read fork destination: %v, want ErrNotFound/ErrNotVisible", err)
	}
	if _, err = service.OperationMonitor.Get(ctx, auth.Principal{
		TenantID: "other",
	}, first.ID); !errors.Is(err, errs.ErrNotFound) && !errors.Is(err, errs.ErrNotVisible) {
		t.Fatalf("foreign tenant discovered operation: %v, want ErrNotFound/ErrNotVisible", err)
	}
}

func TestHavenOperationWaitRetainsWorkerCustodyAfterCommit(t *testing.T) {
	testutil.ParallelLifecycle(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var enteredOnce, releasedOnce sync.Once
	interrupted := errors.New("fixture interrupted after durable completion")
	service, backend, _, _ := testapp.SandboxFixtureWithFault(t, func(point string) error {
		if point != "activation_completed" {
			return nil
		}
		enteredOnce.Do(func() {
			close(entered)
		})
		<-release
		return interrupted
	})
	t.Cleanup(func() {
		releasedOnce.Do(func() {
			close(release)
		})
	})
	accepted, err := service.Sandboxes.AdmitClaim(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, "wait-custody", workflow.Intent{
		Action:     "claim",
		Image:      testfixture.ColdImage,
		Shape:      testfixture.ColdShape,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: "none",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not reach durable completion")
	}
	current, err := service.OperationMonitor.GetForTenant(context.Background(), "tenant", accepted.ID)
	if err != nil || current.Status != "succeeded" {
		t.Fatal("fixture did not publish terminal metadata before blocking", current, err)
	}
	var callers sync.WaitGroup
	for range 16 {
		callers.Go(func() {
			if err := service.Reconcile.Dispatch(accepted.ID); err != nil {
				t.Error(err)
			}
		})
	}
	callers.Wait()
	worker := service.Workers.State(accepted.ID)
	if !worker.Active || worker.Completed || worker.Err != nil {
		t.Fatal("active worker was replaced or prematurely completed", worker)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err = service.OperationMonitor.Wait(ctx, auth.Principal{
		TenantID: "tenant",
	}, accepted.ID); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("terminal metadata escaped the worker completion barrier", err)
	}
	releasedOnce.Do(func() {
		close(release)
	})
	testutil.AwaitColdWorker(t, service, accepted.ID)
	worker = service.Workers.State(accepted.ID)
	if worker.Active || !worker.Completed || !errors.Is(worker.Err, interrupted) {
		t.Fatal("worker result was not published atomically", worker)
	}
	if result, err := service.OperationMonitor.Wait(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, accepted.ID); err != nil || result.Status != "succeeded" {
		t.Fatal("runner diagnostic rewrote committed operation success", result, err)
	}
	if err := service.Reconcile.Dispatch(accepted.ID); err != nil {
		t.Fatal(err)
	}
	testutil.AwaitColdWorker(t, service, accepted.ID)
	worker = service.Workers.State(accepted.ID)
	if worker.Active || !worker.Completed || worker.Err != nil || backend.Count("launch") != 1 {
		t.Fatal("completed replay retained stale diagnostics or duplicated effects", worker)
	}
}
