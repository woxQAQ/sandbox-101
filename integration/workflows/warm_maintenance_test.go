package workflows_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/supply"
)

func TestWarmMaintenanceRetiresUnpublishedMemberWithoutGC(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _ := testapp.GoldenSupplyFixture(t, 1)
	member := refillWarmMember(t, service, "ready")
	unpublishWarmSnapshot(t, service, member.SnapshotID)

	retired := awaitWarmRetirement(t, service)
	if retired != member.VMID {
		t.Fatalf("maintenance retired VM %s, want unpublished member %s", retired, member.VMID)
	}
	requireWarmCustody(t, service, member, 0)
	if err := service.Reconcile.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var refills int
	err := service.State.Database().QueryRowContext(t.Context(), `SELECT COUNT(*) FROM operations WHERE action='refill'`).Scan(&refills)
	if err != nil || refills != 1 {
		t.Fatalf("refill operations after unpublish = %d, want only the original admission: %v", refills, err)
	}
}

func TestWarmMaintenanceReducesTargetWithInflightClonesAcrossRestart(t *testing.T) {
	testutil.ParallelLifecycle(t)
	var faults testfixture.SnapshotFaults
	service, _, _ := testapp.GoldenSupplyFixtureWithFault(t, 2, faults.Check)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	snapshot := testapp.WarmSnapshot(t, service)
	clones := make(map[string]supply.PoolReservation)
	faults.Set(interruptCommittedAdmission)
	for _, key := range []string{
		"first",
		"second",
	} {
		refill, err := service.Supply.AdmitRefill(ctx, principal, key, workflow.Intent{
			Action:     "refill",
			SnapshotID: snapshot,
		})
		if !errors.Is(err, errs.ErrInterrupted) || refill.ID == "" {
			t.Fatalf("%s refill admission: id=%q err=%v", key, refill.ID, err)
		}
		member, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), refill.ID)
		if err != nil || status != "pending" || member.VMID == "" || member.Instance != "" {
			t.Fatalf("%s clone before restart: member=%+v status=%q err=%v", key, member, status, err)
		}
		clones[refill.ID] = member
	}
	faults.Set(nil)
	service = testapp.ReopenWithWarmTargets(t, service, []supply.WarmTarget{
		{
			TenantID:   principal.TenantID,
			SnapshotID: snapshot,
			Target:     1,
		},
	})
	for id, original := range clones {
		finished, err := service.OperationMonitor.Wait(ctx, principal, id)
		if err != nil || finished.Status != "succeeded" || finished.Result.VMID != original.VMID {
			t.Fatalf("resumed refill %s: status=%q VM=%q want VM=%q err=%v", id, finished.Status, finished.Result.VMID, original.VMID, err)
		}
	}
	retired := awaitWarmRetirement(t, service)
	var survivor string
	for _, member := range clones {
		if member.VMID == retired {
			requireWarmCustody(t, service, member, 0)
		} else {
			requireWarmCustody(t, service, member, 1)
			survivor = member.VMID
		}
	}
	ready, err := (supply.ResourceUsage{}).PoolSnapshotUsers(ctx, service.State.Database(), principal.TenantID, snapshot)
	if err != nil || ready != 1 {
		t.Fatalf("target reduced to 1: ready=%d err=%v", ready, err)
	}
	claim, err := service.CommandAdmission.Execute(ctx, principal, "claim-survivor", workflow.Intent{
		Action:     "claim",
		SnapshotID: snapshot,
	})
	if err != nil || claim.Result.VMID != survivor {
		t.Fatalf("warm claim returned VM %q, want surviving clone %q: %v", claim.Result.VMID, survivor, err)
	}
}

func TestWarmMaintenanceIsolatesCorruptMemberFromWorkflowAndLease(t *testing.T) {
	testutil.ParallelLifecycle(t)
	var faults testfixture.SnapshotFaults
	service, _, _ := testapp.GoldenSupplyFixtureWithFault(t, 2, faults.Check)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	bad := refillWarmMember(t, service, "unreadable")
	good := refillWarmMember(t, service, "healthy")
	lease := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "lease", nil, egress.Policy{
		Mode: "none",
	})
	unpublishWarmSnapshot(t, service, bad.SnapshotID)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	db := service.State.Database()
	if err := testutil.RequireWrite(db.ExecContext(ctx, `UPDATE operation_steps SET input_hash='unreadable'
		WHERE step_key='supply' AND operation_id=(SELECT refill_operation_id FROM unclaimed_warm_members WHERE vm_id=?)`, bad.VMID)); err != nil {
		t.Fatal(err)
	}
	settings, err := sandbox.LoadSettings(ctx, db, lease.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	settings.Deadline = time.Now().UTC().Add(-time.Second)
	settings.OnExpire = "kill"
	if err = testutil.RequireWrite(db.ExecContext(ctx, "UPDATE sandboxes SET settings=? WHERE id=?", workflow.Encode(settings), lease.Result.SandboxID)); err != nil {
		t.Fatal(err)
	}
	faults.Set(interruptCommittedAdmission)
	cold, err := service.Sandboxes.AdmitClaim(ctx, principal, "interrupted-cold", workflow.Intent{
		Action: "claim",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
		Policy: egress.Policy{
			Mode: "none",
		},
	})
	if !errors.Is(err, errs.ErrInterrupted) || cold.ID == "" {
		t.Fatalf("cold admission: id=%q err=%v", cold.ID, err)
	}
	faults.Set(nil)
	if err = service.Reconcile.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if result, err := service.OperationMonitor.Wait(ctx, principal, cold.ID); err != nil || result.Status != "succeeded" {
		t.Fatalf("unrelated cold workflow: status=%q err=%v", result.Status, err)
	}
	expiryKey := "expire:" + lease.Result.SandboxID + ":" + settings.Deadline.Format(time.RFC3339Nano)
	expiryID, err := workflow.New(db).OperationIDByTenantKey(ctx, principal.TenantID, expiryKey)
	if err != nil {
		t.Fatalf("maintenance did not admit lease expiration: %v", err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, expiryID); err != nil {
		t.Fatal(err)
	}
	if view, err := service.Catalog.Get(ctx, principal, lease.Result.SandboxID); err != nil || view.State != "terminated" {
		t.Fatalf("expired sandbox: state=%q err=%v", view.State, err)
	}
	requireWarmCustody(t, service, bad, 1)
	if retired := awaitWarmRetirement(t, service); retired != good.VMID {
		t.Fatalf("maintenance retired VM %s, want healthy member %s", retired, good.VMID)
	}
	requireWarmCustody(t, service, good, 0)
	requireWarmCustody(t, service, bad, 1)
}

func interruptCommittedAdmission(point string) error {
	if point == "admission_committed" {
		return errs.ErrInterrupted
	}
	return nil
}

func refillWarmMember(t *testing.T, service *application.App, key string) supply.PoolReservation {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	refill, err := service.CommandAdmission.Execute(ctx, authorization.Principal{
		TenantID: "tenant",
	}, key, workflow.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	})
	if err != nil {
		t.Fatal(err)
	}
	member, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), refill.ID)
	if err != nil || status != "ready" || member.Instance == "" {
		t.Fatalf("refill %s: status=%q instance=%q err=%v", key, status, member.Instance, err)
	}
	return member
}

func unpublishWarmSnapshot(t *testing.T, service *application.App, snapshotID string) {
	t.Helper()
	_, err := service.CommandAdmission.Execute(t.Context(), authorization.Principal{
		TenantID: "tenant",
	}, "unpublish", workflow.Intent{
		Action:       "checkpoint_delete",
		CheckpointID: snapshotID,
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Each fixture expects one warm VM to retire. Only the periodic maintenance
// round drives cleanup here, just as it does on a node with the GC timer off.
func awaitWarmRetirement(t *testing.T, service *application.App) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		if err := service.Reconcile.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
		var vmID string
		err := service.State.Database().QueryRowContext(ctx, `SELECT cleanup_resource_id FROM operation_steps
			WHERE step_key='supply_cleanup' AND status='succeeded' AND cleanup_status='done'`).Scan(&vmID)
		if err == nil {
			return vmID
		}
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal("periodic maintenance did not finish cleanup for an obsolete warm member")
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func requireWarmCustody(t *testing.T, service *application.App, member supply.PoolReservation, want int) {
	t.Helper()
	var warm, live, diskMiB int
	err := service.State.Database().QueryRowContext(t.Context(), `SELECT
		(SELECT COUNT(*) FROM unclaimed_warm_members WHERE vm_id=?),
		(SELECT COUNT(*) FROM vms WHERE id=?),
		(SELECT COALESCE(SUM(storage_mib),0) FROM quota_resources WHERE kind='vm_disk' AND source_operation_id=?)`,
		member.VMID, member.VMID, member.Source.OperationID).Scan(&warm, &live, &diskMiB)
	if err != nil || warm != want || live != want || diskMiB != want*int(testfixture.ColdShape.DiskMiB) {
		t.Fatalf("VM %s: warm=%d live=%d disk=%d MiB, want %d live warm members with matching disk charge: %v", member.VMID, warm, live, diskMiB, want, err)
	}
}
