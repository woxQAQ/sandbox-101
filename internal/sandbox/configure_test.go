package sandbox_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenConfigureRollsBackIncompleteRequest(t *testing.T) {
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
	command := workflow.Intent{
		Action:    "configure",
		SandboxID: id,
		Policy: types.Policy{
			Mode: "proxy",
			AllowedHosts: []string{
				"first.invalid",
				"second.invalid",
			},
		},
	}
	db := service.State.Database()
	// The admitted intent is one document; a faulted admission must retain no key.
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER reject_admission BEFORE INSERT ON operations BEGIN SELECT RAISE(IGNORE); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Sandboxes.AdmitConfigure(ctx, principal, "configure-rules", command); err == nil {
		t.Fatal("admitted a command whose durable intent write failed")
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM operations WHERE scope_id='tenant' AND idem_key='configure-rules'`).Scan(&count); err != nil || count != 0 {
		t.Fatal("rejected command retained its key", count, err)
	}
	if _, err := db.ExecContext(ctx, "DROP TRIGGER reject_admission"); err != nil {
		t.Fatal(err)
	}
	done, err := service.CommandAdmission.Execute(ctx, principal, "configure-rules", command)
	if err != nil {
		t.Fatal(err)
	}
	view, err := service.OperationViews.Get(ctx, principal, done.ID)
	if err != nil || !reflect.DeepEqual(view.Command.Policy, command.Policy) {
		t.Fatal("retry changed command policy", view.Command.Policy, err)
	}
	// A tampered frozen request must not pass as the original command.
	if _, err = db.ExecContext(ctx, "UPDATE operations SET request=replace(request,'second.invalid','changed.invalid') WHERE id=?", done.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = service.OperationViews.Get(ctx, principal, done.ID); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("tampered request returned %v, want ErrManualRecovery", err)
	}
}

func TestHavenConfigureFailureMatrix(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, stage := range []string{
		"inspect",
		"network_off",
		"info",
		"activate",
		"bind",
		"save_intent",
		"running_save",
		"final_settings",
		"fence_delete",
		"fence_ignored",
		"operation_result",
		"commit",
	} {
		t.Run(stage, func(t *testing.T) {
			service, runtime, guest, manager := testapp.SandboxFixture(t)
			principal := auth.Principal{
				TenantID: "tenant",
			}
			wide := types.Policy{
				Mode: "proxy",
				AllowedHosts: []string{
					"old.invalid",
				},
			}
			claim := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "claim", map[string]string{
				"REVISION": "old",
			}, wide)
			before, err := service.Catalog.Get(context.Background(), principal, claim.Result.SandboxID)
			if err != nil {
				t.Fatal(err)
			}
			connection, err := service.Dataplane.Connect(context.Background(), principal, before.ID)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = connection.Close()
			}()
			testutil.WaitFixtureWorker(t, service, claim.ID)
			var statement string
			switch stage {
			case "inspect":
				runtime.Mu.Lock()
				runtime.InspectError = fmt.Errorf("private runtime query failure")
				runtime.Mu.Unlock()
			case "network_off":
				runtime.Before = func(name string, _ loomtypes.Resource) error {
					if name == "network" {
						return fmt.Errorf("private network failure")
					}
					return nil
				}
			case "info", "activate":
				guest.Before = func(name string, _ loomtypes.Resource) error {
					if name == stage {
						return fmt.Errorf("private guest failure")
					}
					return nil
				}
			case "bind":
				manager.Before = func(name string) error {
					if name == "bind" {
						return fmt.Errorf("private bind failure")
					}
					return nil
				}
			case "save_intent":
				statement = `CREATE TRIGGER deny_config BEFORE UPDATE ON sandboxes WHEN CAST(NEW.settings AS TEXT) LIKE '%"REVISION":"new"%' BEGIN SELECT RAISE(ABORT,'private settings refusal'); END`
			case "running_save":
				statement = `CREATE TRIGGER deny_config BEFORE UPDATE OF settings ON sandboxes WHEN NEW.last_error='' BEGIN SELECT RAISE(ABORT,'private running refusal'); END`
			case "final_settings":
				statement = `CREATE TRIGGER deny_config BEFORE UPDATE ON sandboxes WHEN CAST(NEW.settings AS TEXT) LIKE '%"active_epoch"%' AND CAST(NEW.settings AS TEXT) LIKE '%"REVISION":"new"%' BEGIN SELECT RAISE(ABORT,'private final settings refusal'); END`
			case "fence_delete":
				statement = `CREATE TRIGGER deny_config BEFORE UPDATE OF fence_operation_id ON sandboxes WHEN NEW.fence_operation_id IS NULL BEGIN SELECT RAISE(ABORT,'private fence refusal'); END`
			case "fence_ignored":
				statement = `CREATE TRIGGER deny_config BEFORE UPDATE OF fence_operation_id ON sandboxes WHEN NEW.fence_operation_id IS NULL BEGIN SELECT RAISE(IGNORE); END`
			case "operation_result":
				statement = `CREATE TRIGGER deny_config BEFORE UPDATE ON operations WHEN NEW.status='succeeded' BEGIN SELECT RAISE(ABORT,'private result refusal'); END`
			case "commit":
				statement = `CREATE TABLE fault_parent(id INTEGER PRIMARY KEY); CREATE TABLE fault_child(id INTEGER REFERENCES fault_parent(id) DEFERRABLE INITIALLY DEFERRED); CREATE TRIGGER deny_config AFTER UPDATE OF fence_operation_id ON sandboxes WHEN NEW.fence_operation_id IS NULL BEGIN INSERT INTO fault_child VALUES(1); END`
			}
			if statement != "" {
				if _, err = service.State.Database().Exec(statement); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			command := workflow.Intent{
				Action:    "configure",
				SandboxID: before.ID,
				Env: map[string]string{
					"REVISION": "new",
				},
				Policy: types.Policy{
					Mode: "proxy",
					AllowedHosts: []string{
						"new.invalid",
					},
				},
			}
			failed, err := service.CommandAdmission.Execute(ctx, principal, "configure", command)
			if err == nil || failed.Status != "failed" {
				t.Fatal("failure changed accepted goal", failed, err)
			}
			testutil.WaitFixtureWorker(t, service, failed.ID)
			var fence string
			if err = service.State.Database().QueryRow("SELECT fence_operation_id FROM sandboxes WHERE id=? AND fence_operation_id IS NOT NULL", before.ID).Scan(&fence); err != nil || fence != failed.ID {
				t.Fatal("failure lost durable fence", fence, failed, err)
			}
			after, err := service.Catalog.Get(ctx, principal, before.ID)
			if err != nil || after.LastError == "" || after.Instance != before.Instance || !after.Deadline.Equal(before.Deadline) {
				t.Fatal("failure changed identity/lease or lost diagnostic", before, after, err)
			}
			if stage == "save_intent" && (!reflect.DeepEqual(after.Env, before.Env) || !reflect.DeepEqual(after.Policy, before.Policy)) {
				t.Fatal("refused desired settings replaced old intent", before, after)
			}
			manager.Mu.Lock()
			_, bound := manager.Binds[before.ID]
			manager.Mu.Unlock()
			if bound {
				t.Fatal("failed configure retained a proxy binding")
			}
			if err = connection.SetReadDeadline(time.Now().Add(time.Second)); err == nil {
				var buffer [1]byte
				if _, err = connection.Read(buffer[:]); err == nil {
					t.Fatal("failed configure retained old data connection")
				}
			}
			if _, err = service.Dataplane.AdmitData(ctx, principal, before.ID); err == nil {
				t.Fatal("failed configure admitted data")
			}
			runtime.Mu.Lock()
			runtime.InspectError = nil
			runtime.Mu.Unlock()
			runtime.Before = nil
			guest.Before = nil
			manager.Before = nil
			if statement != "" {
				if _, err = service.State.Database().Exec("DROP TRIGGER deny_config"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = service.CommandAdmission.Execute(ctx, principal, "repair", command); err != nil {
				t.Fatal("fresh explicit configure did not repair fence", err)
			}
			original, err := service.OperationMonitor.GetForTenant(ctx, "tenant", failed.ID)
			if err != nil || !reflect.DeepEqual(original, failed) {
				t.Fatal("repair rewrote original terminal", original, failed, err)
			}
			if _, err = service.CommandAdmission.Execute(ctx, principal, "configure", command); err == nil {
				t.Fatal("failed idempotent configure became success")
			}
		})
	}
}

func TestHavenConfigureAdmission(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, guest, _ := testapp.SandboxFixture(t)
	acceptedOperation := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, types.Policy{
		Mode: "none",
	})
	entered, finish := make(chan struct{}), make(chan struct{})
	guest.Before = func(name string, _ loomtypes.Resource) error {
		if name == "activate" {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-finish
		}
		return nil
	}
	first, err := service.Sandboxes.AdmitConfigure(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, "blocked-config", workflow.Intent{
		Action:    "configure",
		SandboxID: acceptedOperation.Result.SandboxID,
		Env: map[string]string{
			"VALUE": "old",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	if _, err = service.Dataplane.AdmitData(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, acceptedOperation.Result.SandboxID); err == nil {
		t.Fatal("configure fence allowed data")
	}
	newer, err := service.Sandboxes.AdmitConfigure(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, "new-config", workflow.Intent{
		Action:    "configure",
		SandboxID: acceptedOperation.Result.SandboxID,
		Env: map[string]string{
			"VALUE": "new",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	close(finish)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err = service.OperationMonitor.Wait(ctx, auth.Principal{
		TenantID: "tenant",
	}, first.ID); err == nil {
		t.Fatal("superseded configuration succeeded")
	}
	if _, err = service.OperationMonitor.Wait(ctx, auth.Principal{
		TenantID: "tenant",
	}, newer.ID); err != nil {
		t.Fatal(err)
	}
	sandboxView, err := service.Dataplane.AdmitData(ctx, auth.Principal{
		TenantID: "tenant",
	}, acceptedOperation.Result.SandboxID)
	if err != nil || sandboxView.Env["VALUE"] != "new" {
		t.Fatal(sandboxView, err)
	}
}

func TestHavenConfigureRejectsConflictingCredentialEnv(t *testing.T) {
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
	version, err := service.State.Credentials().WriteSecretVersion("tenant", map[string]store.SecretEntry{
		"TOKEN": {
			Value: "fixture-marker-not-a-real-credential",
			Hosts: []string{
				"api.example.com",
			},
			Header: "Authorization",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// A plain guest env variable cannot shadow a credential key from the
	// referenced version, and rejected admission must retain no key.
	if _, err := service.Sandboxes.AdmitConfigure(ctx, principal, "colliding", workflow.Intent{
		Action:             "configure",
		SandboxID:          claim.Result.SandboxID,
		CredentialsVersion: version,
		Env: map[string]string{
			"TOKEN": "guest-override",
		},
		Policy: types.Policy{
			Mode: "proxy",
		},
	}); !errors.Is(err, errs.ErrInvalid) {
		t.Fatalf("credential env key collision returned %v, want ErrInvalid", err)
	}
	var count int
	if err := service.State.Database().QueryRowContext(ctx, `SELECT COUNT(*) FROM operations WHERE idem_key='colliding'`).Scan(&count); err != nil || count != 0 {
		t.Fatal("rejected admission retained its key", count, err)
	}
}
