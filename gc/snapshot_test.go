package gc_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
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
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/types"
)

func TestHavenGCReclaimsInternalSleepSnapshot(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, egress.Policy{
		Mode: "none",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if _, err := service.CommandAdmission.Execute(ctx, principal, "pause", workflow.Intent{
		Action:    "pause",
		SandboxID: claim.Result.SandboxID,
	}); err != nil {
		t.Fatal(err)
	}
	paused, err := service.Catalog.Get(ctx, principal, claim.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	protected, err := service.GC.Collect(ctx, authorization.Principal{
		Root:     true,
		TenantID: "root",
	}, "", types.GCOptions{
		DryRun: true,
		Budget: 20 * time.Second,
	})
	if err != nil || len(protected.Candidates) != 0 {
		t.Fatal(protected, err)
	}
	if _, err = service.CommandAdmission.Execute(ctx, principal, "release", workflow.Intent{
		Action:    "release",
		SandboxID: paused.ID,
	}); err != nil {
		t.Fatal(err)
	}
	report, err := service.GC.Collect(ctx, authorization.Principal{
		Root:     true,
		TenantID: "root",
	}, "gc", types.GCOptions{
		Budget: 20 * time.Second,
	})
	if err != nil || len(report.Collected) != 1 || report.Collected[0].ID != paused.SnapshotID {
		t.Fatal(report, err)
	}
	var storage int
	if err = service.State.Database().QueryRow("SELECT COALESCE(SUM(storage_mib),0) FROM quota_resources").Scan(&storage); err != nil || storage != 0 {
		t.Fatal(storage, err)
	}
}

func TestHavenGCRunningForkSnapshot(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	ctx := t.Context()
	tenant := authorization.Principal{
		TenantID: "tenant",
	}
	claims := testfixture.SandboxClaims{
		App: service,
	}
	source := claims.Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	other := claims.Claim(t, "other", nil, egress.Policy{
		Mode: "none",
	})
	sleep, err := service.CommandAdmission.Execute(ctx, tenant, "pause", workflow.Intent{
		Action:    "pause",
		SandboxID: other.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	release := func(id string) {
		t.Helper()
		if _, err := service.CommandAdmission.Execute(ctx, tenant, "release:"+id, workflow.Intent{
			Action:    "release",
			SandboxID: id,
		}); err != nil {
			t.Fatal(err)
		}
	}
	release(other.Result.SandboxID)
	faults.Set(func(point string) error {
		if point == "capture_admitted" {
			return errs.ErrInterrupted
		}
		return nil
	})
	fork, err := service.Forks.AdmitFork(ctx, tenant, "fork", workflow.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     2,
	})
	if !errors.Is(err, errs.ErrInterrupted) || fork.Result.SnapshotID == "" {
		t.Fatal("expected fork awaiting capture", fork, err)
	}
	id := fork.Result.SnapshotID
	report := collectSnapshots(t, service, "capture-pending")
	requireDeferredSnapshot(t, report, id, "capture has no settled publication")
	if len(report.Collected) != 1 || report.Collected[0].ID != sleep.Result.SnapshotID {
		t.Fatal("unrelated sleep snapshot was not collected", report)
	}
	faults.Set(func(point string) error {
		if point == "fork_capture_before_commit" {
			return errs.ErrInterrupted
		}
		return nil
	})
	if handled, err := service.Forks.Resume(fork.ID); !handled || !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal("expected capture awaiting parent handoff", handled, err)
	}
	requireDeferredSnapshot(t, collectSnapshots(t, service, "handoff-pending"), id, "owning control workflow remains unresolved")
	faults.Set(nil)
	if handled, err := service.Forks.Resume(fork.ID); !handled || err != nil {
		t.Fatal("resume fork", handled, err)
	}
	release(source.Result.SandboxID)
	for _, branch := range fork.Result.SandboxIDs {
		requireDeferredSnapshot(t, collectSnapshots(t, service, "backing:"+branch), id, "fork snapshot backing retained")
		release(branch)
	}
	// A new resource reader can pin the internal snapshot after the fork's own
	// branches retire. Stop before dispatch to exercise the lease without a backing.
	faults.Set(func(point string) error {
		if point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	})
	request := machine.CloneRequest{
		TenantID:   tenant.TenantID,
		Key:        "reader",
		SnapshotID: id,
	}
	reader, err := service.Provisioning.AdmitClone(ctx, request)
	if !errors.Is(err, errs.ErrInterrupted) || reader.ID == "" {
		t.Fatal("expected reader lease before dispatch", reader, err)
	}
	requireDeferredSnapshot(t, collectSnapshots(t, service, "reader"), id, "source lease retained")
	faults.Set(nil)
	if _, err := service.Provisioning.AdmitClone(ctx, request); err != nil {
		t.Fatal(err)
	}
	if step := testutil.AwaitColdWorker(t, service, reader.ID); step.Status != "succeeded" {
		t.Fatal("clone reader did not finish", step.Status)
	}
	retirement, err := service.VMReclamation.AdmitRelease(ctx, machine.ReleaseRequest{
		TenantID:  tenant.TenantID,
		Key:       "release-reader",
		SandboxID: reader.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if step := testutil.AwaitColdWorker(t, service, retirement.ID); step.Status != "succeeded" {
		t.Fatal("reader retirement did not finish", step.Status)
	}
	report = collectSnapshots(t, service, "retired")
	if len(report.Collected) != 1 || report.Collected[0].ID != id {
		t.Fatal("fork snapshot survived its last reader", report)
	}
}

func TestHavenGCCompensatedForkSnapshot(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	ctx, db := t.Context(), service.State.Database()
	tenant := authorization.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	faults.Set(func(point string) error {
		if point == "provision_resources_funded" {
			return errs.ErrExhausted
		}
		return nil
	})
	fork, err := service.CommandAdmission.Execute(ctx, tenant, "fork", workflow.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     2,
	})
	if err == nil || fork.Status != "failed" {
		t.Fatal("expected allocation refusal", fork, err)
	}
	group, err := sandbox.LoadFork(ctx, db, fork.ID)
	if err != nil || group.State.Phase != "failed" || group.State.Batch != nil || group.State.Snapshot == nil {
		t.Fatal("expected completed compensation with its capture", group.State, err)
	}
	faults.Set(nil)
	id := fork.Result.SnapshotID
	requireDeferredSnapshot(t, collectSnapshots(t, service, "raw"), id, "raw capture cleanup not retired")
	if _, err := service.CommandAdmission.Execute(ctx, tenant, "release", workflow.Intent{
		Action:    "release",
		SandboxID: source.Result.SandboxID,
	}); err != nil {
		t.Fatal(err)
	}
	var progress []byte
	if err := db.QueryRowContext(ctx, `SELECT progress FROM operation_steps WHERE operation_id=? AND step_key='fork_group'`, fork.ID).Scan(&progress); err != nil {
		t.Fatal(err)
	}
	// Remove the parent's publication anchor after inventory freezes its candidate.
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER lose_fork_proof AFTER INSERT ON operation_steps WHEN NEW.step_key='gc' BEGIN
		UPDATE operation_steps SET progress=json_remove(progress,'$.publication_hash') WHERE step_key='fork_group'; END`); err != nil {
		t.Fatal(err)
	}
	report := collectSnapshots(t, service, "lost-proof")
	if len(report.Candidates) != 1 || report.Candidates[0].ID != id || len(report.Collected) != 0 || len(report.Deferred) != 1 || report.Deferred[0].ID != id || report.Deferred[0].OperationID != "" {
		t.Fatal("missing fork proof reached deletion admission", report)
	}
	var live, charged, deletions int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM snapshots WHERE id=? AND deleting=0),
		(SELECT count(*) FROM quota_resources WHERE resource_key=? AND kind='snapshot'),
		(SELECT count(*) FROM operation_steps WHERE step_key='snapshot_delete' AND candidate_resource_id=?)`, id, id, id).Scan(&live, &charged, &deletions); err != nil || live != 1 || charged != 1 || deletions != 0 {
		t.Fatal("lost proof changed snapshot custody", live, charged, deletions, err)
	}
	if _, err := db.ExecContext(ctx, `DROP TRIGGER lose_fork_proof`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE operation_steps SET progress=? WHERE operation_id=? AND step_key='fork_group'`, progress, fork.ID); err != nil {
		t.Fatal(err)
	}
	report = collectSnapshots(t, service, "settled")
	if len(report.Collected) != 1 || report.Collected[0].ID != id {
		t.Fatal("zero-branch fork snapshot survived compensation and raw cleanup", report)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM quota_resources WHERE resource_key=? AND kind='snapshot'`, id).Scan(&charged); err != nil || charged != 0 {
		t.Fatal("fork snapshot still charged", charged, err)
	}
	if original, err := service.OperationMonitor.GetForTenant(ctx, tenant.TenantID, fork.ID); err != nil || !reflect.DeepEqual(original, fork) {
		t.Fatal("collection changed the failed fork", original, err)
	}
}

func collectSnapshots(t *testing.T, service *application.App, key string) types.GCReport {
	t.Helper()
	report, err := service.GC.Collect(t.Context(), authorization.Principal{
		Root:     true,
		TenantID: "root",
	}, key, types.GCOptions{
		Budget: 15 * time.Second,
	})
	if err != nil || report.Blocked {
		t.Fatal("collect", key, report, err)
	}
	return report
}

func requireDeferredSnapshot(t *testing.T, report types.GCReport, id, reason string) {
	t.Helper()
	matches := func(item types.GCItem) bool {
		return item.Kind == "snapshot" && item.ID == id
	}
	index := slices.IndexFunc(report.Deferred, matches)
	if index < 0 || report.Deferred[index].Reason != reason || slices.ContainsFunc(report.Candidates, matches) || slices.ContainsFunc(report.Collected, matches) {
		t.Fatalf("snapshot %s should be deferred for %q: %+v", id, reason, report)
	}
}
