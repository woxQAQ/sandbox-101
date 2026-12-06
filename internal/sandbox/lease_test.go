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
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenRenewRejectedWriteKeepsLeaseAndRequest(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, state := range []string{
		"running",
		"paused",
	} {
		for _, rejection := range []string{
			"ABORT",
			"IGNORE",
		} {
			t.Run(state+"/"+rejection, func(t *testing.T) {
				service, _, _, _ := testapp.SandboxFixture(t)
				principal := auth.Principal{
					TenantID: "tenant",
				}
				claim := (testfixture.SandboxClaims{
					App: service,
				}).Claim(t, "claim", nil, types.Policy{
					Mode: "none",
				})
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				id := claim.Result.SandboxID
				if state == "paused" {
					if _, err := service.CommandAdmission.Execute(ctx, principal, "pause", workflow.Intent{
						Action:    "pause",
						SandboxID: id,
					}); err != nil {
						t.Fatal(err)
					}
				}
				before, err := sandbox.LoadSettings(ctx, service.State.Database(), id)
				if err != nil {
					t.Fatal(err)
				}
				raise := "RAISE(IGNORE)"
				if rejection == "ABORT" {
					raise = "RAISE(ABORT,'lease write rejected')"
				}
				if _, err = service.State.Database().ExecContext(ctx, fmt.Sprintf("CREATE TRIGGER reject_renew BEFORE UPDATE OF settings ON sandboxes BEGIN SELECT %s; END", raise)); err != nil {
					t.Fatal(err)
				}
				command := workflow.Intent{
					Action:     "renew",
					SandboxID:  id,
					TTLSeconds: 120,
				}
				if accepted, err := service.Lifecycle.AdmitRenew(ctx, principal, "renew-held", command); err == nil || accepted.ID != "" {
					t.Fatal("rejected lease write admitted a request", accepted, err)
				}
				after, err := sandbox.LoadSettings(ctx, service.State.Database(), id)
				if err != nil || !reflect.DeepEqual(after, before) {
					t.Fatal("rejected renewal changed lease or configuration", after, err)
				}
				var requests int
				if err = service.State.Database().QueryRowContext(ctx, "SELECT COUNT(*) FROM operations WHERE scope_kind='tenant' AND scope_id='tenant' AND idem_key='renew-held'").Scan(&requests); err != nil || requests != 0 {
					t.Fatal("rejected renewal committed an operation", requests, err)
				}
				if _, err = service.State.Database().ExecContext(ctx, "DROP TRIGGER reject_renew"); err != nil {
					t.Fatal(err)
				}
				accepted, err := service.Lifecycle.AdmitRenew(ctx, principal, "renew-held", command)
				if err != nil || accepted.Status != "succeeded" {
					t.Fatal("repaired renewal failed", accepted, err)
				}
				after, err = sandbox.LoadSettings(ctx, service.State.Database(), id)
				if err != nil || after.Generation != before.Generation || after.ActiveEpoch != before.ActiveEpoch || after.Instance != before.Instance || reflect.DeepEqual(after, before) {
					t.Fatal("renewal changed identity or did not update the lease", after, err)
				}
				replay, err := service.Lifecycle.AdmitRenew(ctx, principal, "renew-held", command)
				if err != nil || !reflect.DeepEqual(replay, accepted) {
					t.Fatal("renewal replay changed operation", replay, err)
				}
				replayed, err := sandbox.LoadSettings(ctx, service.State.Database(), id)
				if err != nil || !reflect.DeepEqual(replayed, after) {
					t.Fatal("renewal replay extended the lease again", replayed, err)
				}
			})
		}
	}
}

func TestHavenRenewPreservesConfiguration(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, types.Policy{
		Mode: "none",
	})
	id := claim.Result.SandboxID
	before, err := sandbox.LoadSettings(context.Background(), service.State.Database(), id)
	if err != nil {
		t.Fatal(err)
	}
	acceptedRecord, err := service.Lifecycle.AdmitRenew(context.Background(), auth.Principal{
		TenantID:  "tenant",
		SandboxID: id,
	}, "renew", workflow.Intent{
		Action:     "renew",
		SandboxID:  id,
		TTLSeconds: 120,
	})
	if err != nil {
		t.Fatal(err)
	}
	after, err := sandbox.LoadSettings(context.Background(), service.State.Database(), id)
	if err != nil || !after.Deadline.After(before.Deadline) || after.Generation != before.Generation || after.ActiveEpoch != before.ActiveEpoch || after.Instance != before.Instance {
		t.Fatal(before, after, err)
	}
	replay, err := service.Lifecycle.AdmitRenew(context.Background(), auth.Principal{
		TenantID:  "tenant",
		SandboxID: id,
	}, "renew", workflow.Intent{
		Action:     "renew",
		SandboxID:  id,
		TTLSeconds: 120,
	})
	if err != nil || replay.ID != acceptedRecord.ID {
		t.Fatal(replay, err)
	}
	if _, err = service.Lifecycle.AdmitRenew(context.Background(), auth.Principal{
		TenantID: "other",
	}, "renew", workflow.Intent{
		Action:    "renew",
		SandboxID: id,
	}); !errors.Is(err, errs.ErrNotFound) && !errors.Is(err, errs.ErrNotVisible) {
		t.Fatalf("foreign renew returned %v, want ErrNotFound/ErrNotVisible", err)
	}
	if _, err = service.Lifecycle.AdmitLifecycle(context.Background(), principal, "stale-expiration", workflow.Intent{
		Action:        "release",
		SandboxID:     id,
		LeaseDeadline: before.Deadline,
	}); !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("stale deadline release returned %v, want ErrConflict", err)
	}
	if _, err = service.Dataplane.AdmitData(context.Background(), principal, id); err != nil {
		t.Fatal(err)
	}
}

func TestHavenRenewReplayRequiresTerminalOperation(t *testing.T) {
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
		Action:     "renew",
		SandboxID:  id,
		TTLSeconds: 120,
	}
	before, err := sandbox.LoadSettings(ctx, service.State.Database(), id)
	if err != nil {
		t.Fatal(err)
	}

	// Seed an inconsistent renewal that has an authenticated request but no completion.
	original := workflow.State{
		ID:     workflow.NewID("op-"),
		Key:    "renew-pending",
		Status: "pending",
		Result: workflow.Result{
			SandboxID: id,
			VMID:      claim.Result.VMID,
		},
	}
	request := workflow.CommandRequest(command)
	operations := workflow.NewRepository(service.State.Database())
	if err = operations.RecordAdmission(ctx, workflow.Admission{
		ID:         original.ID,
		ScopeKind:  "tenant",
		ScopeID:    principal.TenantID,
		Key:        original.Key,
		CallerRole: workflow.CallerRole(principal),
		Request:    request,
		Result:     original.Result,
	}); err != nil {
		t.Fatal(err)
	}

	changed := command
	changed.TTLSeconds++
	if _, err = service.Lifecycle.AdmitRenew(ctx, principal, original.Key, changed); !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("changed renewal parameters returned %v, want conflict", err)
	}
	replay, err := service.Lifecycle.AdmitRenew(ctx, principal, original.Key, command)
	if !errors.Is(err, errs.ErrManualRecovery) || !reflect.DeepEqual(replay, original) {
		t.Errorf("renewal replay returned %+v, %v, want the original operation and manual recovery", replay, err)
	}
	if worker := service.Workers.State(original.ID); worker.Active || worker.Completed {
		t.Errorf("renewal replay dispatched a worker: %+v", worker)
	}
	stored, err := service.OperationMonitor.Get(ctx, principal, original.ID)
	if err != nil || !reflect.DeepEqual(stored, original) {
		t.Errorf("renewal replay changed the persisted operation: %+v, %v", stored, err)
	}
	after, err := sandbox.LoadSettings(ctx, service.State.Database(), id)
	if err != nil || !reflect.DeepEqual(after, before) {
		t.Errorf("renewal replay changed lease or configuration: %+v, %v", after, err)
	}
}

func TestHavenLeaseReaper(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, state := range []string{
		"kill",
		"pause",
		"paused",
	} {
		t.Run(state, func(t *testing.T) {
			service, _, _, _ := testapp.SandboxFixture(t)
			principal := auth.Principal{
				TenantID: "tenant",
			}
			claim := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "claim", nil, types.Policy{
				Mode: "none",
			})
			id := claim.Result.SandboxID
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if state == "paused" {
				if _, err := service.CommandAdmission.Execute(ctx, principal, "pause", workflow.Intent{
					Action:    "pause",
					SandboxID: id,
				}); err != nil {
					t.Fatal(err)
				}
			}
			settings, err := sandbox.LoadSettings(ctx, service.State.Database(), id)
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().UTC().Add(-time.Second)
			if state == "paused" {
				settings.PausedUntil = deadline
			} else {
				settings.Deadline = deadline
				settings.OnExpire = state
			}
			if err = testutil.RequireWrite(service.State.Database().ExecContext(ctx, "UPDATE sandboxes SET settings=? WHERE id=?", workflow.Encode(settings), id)); err != nil {
				t.Fatal(err)
			}
			if _, err = service.Lifecycle.AdmitRenew(ctx, principal, "late-renew", workflow.Intent{
				Action:    "renew",
				SandboxID: id,
			}); !errors.Is(err, errs.ErrConflict) {
				t.Fatalf("expired lease renew returned %v, want ErrConflict", err)
			}
			if err = service.Lifecycle.Reap(ctx); err != nil {
				t.Fatal(err)
			}
			var acceptedRecord string
			if err = service.State.Database().QueryRowContext(ctx, "SELECT id FROM operations WHERE scope_id='tenant' AND idem_key=?", "expire:"+id+":"+deadline.Format(time.RFC3339Nano)).Scan(&acceptedRecord); err != nil {
				t.Fatal(err)
			}
			if _, err = service.OperationMonitor.Wait(ctx, principal, acceptedRecord); err != nil {
				t.Fatal(err)
			}
			sandboxView, err := service.Catalog.Get(ctx, principal, id)
			want := "terminated"
			if state == "pause" {
				want = "paused"
			}
			if err != nil || sandboxView.State != want {
				t.Fatal(sandboxView, err)
			}
		})
	}
}
