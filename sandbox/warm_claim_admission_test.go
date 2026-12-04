package sandbox_test

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/supply"
)

// A claim names exactly one source: a published snapshot fixes its own shape,
// while a cold claim names an image and shape. Ownership and material checks
// happen before any slot is reserved.
func TestClaimSourceContract(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _ := testapp.GoldenSupplyFixture(t, 0)
	ctx := t.Context()
	snapshotID := testapp.WarmSnapshot(t, service)
	for _, tc := range []struct {
		name    string
		tenant  string
		command operation.Intent
		want    error
	}{
		{"snapshot with explicit shape", "tenant", operation.Intent{
			Action:     "claim",
			SnapshotID: snapshotID,
			Shape:      testfixture.ColdShape,
		}, errs.ErrInvalid},
		{"no source", "tenant", operation.Intent{
			Action: "claim",
		}, errs.ErrInvalid},
		{"both sources", "tenant", operation.Intent{
			Action:     "claim",
			SnapshotID: snapshotID,
			Image:      testfixture.ColdImage,
			Shape:      testfixture.ColdShape,
		}, errs.ErrInvalid},
		{"foreign snapshot", "other", operation.Intent{
			Action:     "claim",
			SnapshotID: snapshotID,
		}, errs.ErrNotFound},
		{"unknown image", "tenant", operation.Intent{
			Action: "claim",
			Image:  "sha256:" + strings.Repeat("b", 64),
			Shape:  testfixture.ColdShape,
		}, errs.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := service.Sandboxes.AdmitClaim(ctx, authorization.Principal{
				TenantID: tc.tenant,
			}, tc.name, tc.command)
			if !errors.Is(err, tc.want) {
				t.Fatalf("claim returned %v, want %v", err, tc.want)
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
		SnapshotID: testapp.WarmSnapshot(t, service),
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
				SnapshotID: testapp.WarmSnapshot(t, service),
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
	if err = service.State.Database().QueryRowContext(ctx, `SELECT COUNT(*) FROM operation_steps WHERE step_key='warm_claim' AND CAST(progress AS TEXT) LIKE '%"refill_operation_id":"'||?||'"%'`, refill.ID).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("ready member has %d claims: %v", claims, err)
	}
}

func TestWarmClaimRollsBackBeforeCommit(t *testing.T) {
	testutil.ParallelLifecycle(t)
	interrupted := errors.New("warm claim interrupted before commit")
	var injected atomic.Bool
	service, runtime, _ := testapp.GoldenSupplyFixtureWithFault(t, 1, func(point string) error {
		if point == "warm_claim_admission_before_commit" && injected.CompareAndSwap(false, true) {
			return interrupted
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", operation.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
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
	command := operation.Intent{
		Action:     "claim",
		SnapshotID: testapp.WarmSnapshot(t, service),
		Policy: egress.Policy{
			Mode: "none",
		},
	}
	if _, err = service.CommandAdmission.Execute(ctx, principal, "claim", command); !errors.Is(err, interrupted) {
		t.Fatalf("claim error = %v, want %v", err, interrupted)
	}
	retained, status, err := supply.LoadPoolReservation(ctx, db, refill.ID)
	if err != nil || status != "ready" || !reflect.DeepEqual(retained, original) {
		t.Fatal("failed admission changed the original ready reservation", err)
	}
	if id, err := operation.New(db).OperationIDByTenantKey(ctx, principal.TenantID, "claim"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("operation for failed claim = %q, want no row: %v", id, err)
	}
	warmMembers, err := (supply.ResourceUsage{}).WarmMembers(ctx, db)
	if err != nil || warmMembers != 1 {
		t.Fatalf("failed claim left %d unclaimed warm members for refill %s, want 1: %v", warmMembers, refill.ID, err)
	}
	usageAfter, err := quota.TenantUsage(ctx, db, principal.TenantID)
	if err != nil || usageAfter != usageBefore {
		t.Fatalf("tenant usage after failed claim = %+v, want %+v: %v", usageAfter, usageBefore, err)
	}
	if runtime.Count("launch") != launches {
		t.Fatal("failed admission launched a replacement VM")
	}
	claimed, err := service.CommandAdmission.Execute(ctx, principal, "claim", command)
	if err != nil || claimed.Result.VMID != refill.Result.VMID || runtime.Count("launch") != launches {
		t.Fatal("retry did not reuse the original warm resource", claimed, err)
	}
	ready, err := service.Dataplane.AdmitData(ctx, principal, claimed.Result.SandboxID)
	if err != nil || ready.State != "running" || ready.VMID != refill.Result.VMID {
		t.Fatal("retried claim did not complete activation", ready, err)
	}
}
