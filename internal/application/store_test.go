package application_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenStartupRejectsChangedOperationHistoryBeforeEffects(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, corruption := range []string{
		"identity",
		"sandbox_epoch",
		"missing_sandbox",
		"accepted_command",
		"missing_private_request",
		"header_conflict",
	} {
		t.Run(corruption, func(t *testing.T) {
			service, runtime, _, _ := testapp.SandboxFixture(t)
			claim := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "public-corruption", nil, types.Policy{
				Mode: "none",
			})
			id := claim.ID
			var statement string
			switch corruption {
			case "missing_private_request":
				id, _ = testfixture.SeedPendingImageImport(t, service.State)
				statement = "UPDATE operations SET request=NULL WHERE id=?"
			case "header_conflict":
				id, _ = testfixture.SeedPendingImageImport(t, service.State)
				statement = "UPDATE operations SET action='gc' WHERE id=?"
			case "accepted_command":
				statement = "UPDATE operations SET request=replace(request,'\"mode\":\"none\"','\"mode\":\"proxy\"') WHERE id=?"
			case "identity":
				statement = "UPDATE operations SET idem_key='changed-request-identity' WHERE id=?"
			case "missing_sandbox":
				statement = "UPDATE operations SET publication=NULL WHERE id=?"
			case "sandbox_epoch":
				statement = "UPDATE operations SET publication=replace(publication,'\"creation_epoch\":\"','\"creation_epoch\":\"changed-') WHERE id=?"
			}
			_, err := service.State.Database().Exec(statement, id)
			if err != nil {
				t.Fatal(err)
			}
			options := service.Options
			options.Initialize = false
			if err = service.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			before := testutil.StoreSnapshot(t, options.StateDir)
			launches := runtime.Count("launch")
			opened, err := application.Open(options)
			if opened != nil {
				_ = opened.Close(context.Background())
			}
			if !errors.Is(err, store.ErrRecovery) {
				t.Fatal("corrupt delivery passed startup", err)
			}
			if after := testutil.StoreSnapshot(t, options.StateDir); !reflect.DeepEqual(before, after) {
				t.Fatal("rejected delivery changed private state")
			}
			if runtime.Count("launch") != launches {
				t.Fatal("rejected delivery launched effects")
			}
		})
	}
}

func TestHavenStartupRejectsMalformedWarmStepBeforeEffects(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := testapp.GoldenSupplyFixtureWithFault(t, 1, func(point string) error {
		if point == "activation_off_intent" {
			return errs.ErrInterrupted
		}
		return nil
	})
	principal := auth.Principal{
		TenantID: "tenant",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := service.CommandAdmission.Execute(ctx, principal, "refill", workflow.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	}); err != nil {
		t.Fatal(err)
	}
	claim, err := service.Sandboxes.AdmitClaim(ctx, principal, "warm", workflow.Intent{
		Action:     "claim",
		SnapshotID: testapp.WarmSnapshot(t, service),
		Policy: types.Policy{
			Mode: "none",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, claim.ID); !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal(err)
	}
	testutil.WaitFixtureWorker(t, service, claim.ID)
	if _, err = service.State.Database().Exec("UPDATE operation_steps SET progress=NULL WHERE operation_id=? AND step_key='warm_claim'", claim.ID); err != nil {
		t.Fatal(err)
	}
	options := service.Options
	options.Initialize = false
	options.Fault = nil
	if err = service.Close(ctx); err != nil {
		t.Fatal(err)
	}
	before := testutil.StoreSnapshot(t, options.StateDir)
	launches := runtime.Count("launch")
	opened, err := application.Open(options)
	if opened != nil {
		_ = opened.Close(ctx)
	}
	if !errors.Is(err, store.ErrRecovery) {
		t.Fatal("malformed durable step passed startup", err)
	}
	if after := testutil.StoreSnapshot(t, options.StateDir); !reflect.DeepEqual(before, after) {
		for path, value := range before {
			if !reflect.DeepEqual(after[path], value) {
				t.Log("changed", path, value, after[path])
			}
		}
		for path := range after {
			if _, ok := before[path]; !ok {
				t.Log("created", path)
			}
		}
		t.Fatal("rejected startup changed private durable state")
	}
	if runtime.Count("launch") != launches {
		t.Fatal("rejected step started runtime effects")
	}
}

func TestHavenStartupRejectsTruncatedForkProgress(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, types.Policy{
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
		if point == "fork_allocated" {
			return errs.ErrInterrupted
		}
		return nil
	})
	fork, err := service.Forks.AdmitFork(ctx, principal, "batch", workflow.Intent{
		Action:       "fork",
		CheckpointID: checkpoint.Result.CheckpointID,
		Count:        2,
		Policy: types.Policy{
			Mode: "none",
		},
	})
	if fork.ID == "" {
		t.Fatal(err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, fork.ID); !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal(err)
	}
	testutil.WaitFixtureWorker(t, service, fork.ID)
	// Truncate the allocated branch list: two targets but zero recorded children.
	if _, err = service.State.Database().Exec(`UPDATE operation_steps SET progress=replace(progress,'"child_count":2','"child_count":0') WHERE operation_id=? AND step_key='fork_group'`, fork.ID); err != nil {
		t.Fatal(err)
	}
	options := service.Options
	options.Initialize = false
	options.Fault = nil
	if err = service.Close(ctx); err != nil {
		t.Fatal(err)
	}
	before := testutil.StoreSnapshot(t, options.StateDir)
	launches := runtime.Count("launch")
	opened, err := application.Open(options)
	if opened != nil {
		_ = opened.Close(ctx)
	}
	if !errors.Is(err, store.ErrRecovery) {
		t.Fatal("truncated fork progress passed startup", err)
	}
	if after := testutil.StoreSnapshot(t, options.StateDir); !reflect.DeepEqual(before, after) {
		t.Fatal("rejected startup changed private durable state")
	}
	if runtime.Count("launch") != launches {
		t.Fatal("rejected step started runtime effects")
	}
}

func TestHavenStartupRejectsUnrecognizedStepKey(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _, _ := testapp.SandboxFixture(t)
	ctx := t.Context()
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "unknown-step", nil, types.Policy{
		Mode: "none",
	})
	if _, err := service.State.Database().ExecContext(
		ctx,
		`UPDATE operations SET status='running', finished_at='' WHERE id=?`,
		claim.ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := service.State.Database().ExecContext(
		ctx,
		`UPDATE operation_steps SET step_key='unrecognized_step', status='running' WHERE operation_id=? AND step_key='activate'`,
		claim.ID,
	); err != nil {
		t.Fatal(err)
	}
	options := service.Options
	options.Initialize = false
	if err := service.Close(ctx); err != nil {
		t.Fatal(err)
	}
	before := testutil.StoreSnapshot(t, options.StateDir)
	launches := runtime.Count("launch")
	opened, err := application.Open(options)
	if opened != nil {
		_ = opened.Close(ctx)
	}
	if !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("unrecognized step key passed startup: %v", err)
	}
	if after := testutil.StoreSnapshot(t, options.StateDir); !reflect.DeepEqual(before, after) {
		t.Fatal("rejected startup changed private durable state")
	}
	if runtime.Count("launch") != launches {
		t.Fatal("rejected step started runtime effects")
	}
}
