package sandbox_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/supply"
)

func TestWarmClaimRechecksRequestedTemplate(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _ := testapp.GoldenSupplyFixture(t, 0)
	ctx := t.Context()
	template, err := service.TemplateCatalog.Owned(ctx, "tenant", "golden")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		tenantID   string
		templateID string
		want       error
	}{
		{"other", "golden", errs.ErrNotFound},
		{"tenant", "cold", errs.ErrConflict},
	} {
		t.Run(tc.tenantID+"/"+tc.templateID, func(t *testing.T) {
			prepared, err := service.AdmissionPolicy.PrepareCommand(operation.Intent{
				Action:     "claim",
				TemplateID: tc.templateID,
			})
			if err != nil {
				t.Fatal(err)
			}
			_, found, err := service.WarmClaims.Admit(ctx, sandbox.WarmClaimRequest{
				Principal: authorization.Principal{
					TenantID: tc.tenantID,
				},
				Key: "claim",
				Admission: sandbox.ClaimAdmission{
					PreparedCommand: *prepared,
				},
				Template: template,
			})
			if found || !errors.Is(err, tc.want) {
				t.Fatalf("admission with mismatched template returned found=%t, err=%v, want %v", found, err, tc.want)
			}
		})
	}
}

func TestConcurrentClaimsConsumeReadySlotOnce(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _ := testapp.GoldenSupplyFixture(t, 1)
	ctx := t.Context()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", operation.Intent{
		Action:     "refill",
		TemplateID: "golden",
	})
	if err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		claim operation.State
		err   error
	}
	results := make(chan outcome, 2)
	start := make(chan struct{})
	for _, key := range []string{
		"first",
		"second",
	} {
		go func() {
			<-start
			claim, err := service.CommandAdmission.Execute(ctx, principal, key, operation.Intent{
				Action:     "claim",
				TemplateID: "golden",
			})
			results <- outcome{
				claim: claim,
				err:   err,
			}
		}()
	}
	close(start)
	ids := map[string]bool{}
	warm := 0
	for range 2 {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		ids[r.claim.Result.SandboxID] = true
		if r.claim.Result.VMID == refill.Result.VMID {
			warm++
		}
	}
	if len(ids) != 2 || warm != 1 || !ids[refill.Result.SandboxID] {
		t.Fatalf("claims returned sandbox IDs %v and used the ready VM %d times", ids, warm)
	}
	var claims int
	if err = service.State.Database().QueryRowContext(ctx, "SELECT COUNT(*) FROM warm_claims WHERE refill_operation_id=?", refill.ID).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("ready slot has %d claims: %v", claims, err)
	}
}

func TestWarmClaimRollsBackWhenSlotSelectionFails(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, scenario := range []struct {
		name      string
		rejection string
	}{
		{"ignore", "IGNORE"},
		{"abort", "ABORT,'pool-write-refused'"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			service, runtime, _ := testapp.GoldenSupplyFixture(t, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", operation.Intent{
				Action:     "refill",
				TemplateID: "golden",
			})
			if err != nil {
				t.Fatal(err)
			}
			db := service.State.Database()
			original, status, err := supply.LoadPoolReservation(ctx, db, refill.ID)
			if err != nil || status != "ready" {
				t.Fatalf("refill reservation status = %q, want ready: %v", status, err)
			}
			usageBefore, err := quota.TenantUsage(ctx, db, principal.TenantID)
			if err != nil {
				t.Fatal(err)
			}
			launches := runtime.Count("launch")
			trigger := fmt.Sprintf("CREATE TRIGGER reject_pool_selection BEFORE UPDATE OF status ON pool_slots WHEN NEW.status='selected' BEGIN SELECT RAISE(%s); END", scenario.rejection)
			if _, err = db.ExecContext(ctx, trigger); err != nil {
				t.Fatal(err)
			}
			command := operation.Intent{
				Action:     "claim",
				TemplateID: "golden",
				Policy: egress.Policy{
					Mode: "none",
				},
			}
			if _, err = service.CommandAdmission.Execute(ctx, principal, "claim", command); err == nil {
				t.Fatal("claim accepted without acquiring the selected pool reservation")
			}
			retained, status, err := supply.LoadPoolReservation(ctx, db, refill.ID)
			if err != nil || status != "ready" || !reflect.DeepEqual(retained, original) {
				t.Fatal("failed selection changed the original ready reservation", err)
			}
			if id, err := operation.New(db).OperationIDByTenantKey(ctx, principal.TenantID, "claim"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("operation for failed claim = %q, want no row: %v", id, err)
			}
			warmRefs, err := quota.CountResourceReference(ctx, db, quota.ResourceReference{
				Kind:       "vm",
				ID:         refill.Result.VMID,
				HolderKind: "warm",
				HolderID:   refill.ID,
			})
			if err != nil || warmRefs != 1 {
				t.Fatalf("refill %s holds %d warm references to VM %s, want 1: %v", refill.ID, warmRefs, refill.Result.VMID, err)
			}
			usageAfter, err := quota.TenantUsage(ctx, db, principal.TenantID)
			if err != nil || usageAfter != usageBefore {
				t.Fatalf("tenant usage after failed claim = %+v, want %+v: %v", usageAfter, usageBefore, err)
			}
			if runtime.Count("launch") != launches {
				t.Fatal("failed selection launched a replacement VM")
			}
			if _, err = db.ExecContext(ctx, "DROP TRIGGER reject_pool_selection"); err != nil {
				t.Fatal(err)
			}
			claimed, err := service.CommandAdmission.Execute(ctx, principal, "claim", command)
			if err != nil || claimed.Result.VMID != refill.Result.VMID || runtime.Count("launch") != launches {
				t.Fatal("retry did not reuse the original warm resource", claimed, err)
			}
			ready, err := service.Dataplane.AdmitData(ctx, principal, claimed.Result.SandboxID)
			if err != nil || ready.State != "running" || ready.VMID != refill.Result.VMID {
				t.Fatal("retried claim did not complete activation", ready, err)
			}
		})
	}
}
