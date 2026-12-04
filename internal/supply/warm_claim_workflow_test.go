package supply_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestWarmClaimResumesAfterUnknownObservation(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := testapp.GoldenSupplyFixture(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", workflow.Intent{
		Action:     "refill",
		SnapshotID: testapp.WarmSnapshot(t, service),
	})
	if err != nil {
		t.Fatal(err)
	}
	launches := runtime.Count("launch")
	runtime.Mu.Lock()
	runtime.InspectError = errors.New("fixture observation unavailable")
	runtime.Mu.Unlock()
	command := workflow.Intent{
		Action:     "claim",
		SnapshotID: testapp.WarmSnapshot(t, service),
	}
	pending, err := service.CommandAdmission.Execute(ctx, principal, "claim", command)
	if !errors.Is(err, errs.ErrUnknown) || pending.ID == "" || workflow.IsTerminal(pending.Status) {
		t.Fatalf("unconfirmed warm activation returned status %q, err %v", pending.Status, err)
	}
	db := service.State.Database()
	if _, _, err = machine.LoadChildOperation(ctx, db, pending.ID, "warm_release"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unexpected warm release lookup after unknown observation: %v", err)
	}
	selected, status, err := supply.LoadPoolReservation(ctx, db, refill.ID)
	if err != nil || status != "selected" || selected.VMID != refill.Result.VMID {
		t.Fatalf("warm reservation after unknown observation = %q, %v", status, err)
	}
	runtime.Mu.Lock()
	runtime.InspectError = nil
	runtime.Mu.Unlock()
	service = testapp.ReopenCloneService(t, service, service.Options.Backend)
	done, err := service.CommandAdmission.Execute(ctx, principal, "claim", command)
	if err != nil || done.ID != pending.ID || done.Status != "succeeded" || runtime.Count("launch") != launches {
		t.Fatalf("retry returned operation %q status %q, err %v", done.ID, done.Status, err)
	}
	ready, err := service.Dataplane.AdmitData(ctx, principal, selected.SandboxID)
	if err != nil || ready.VMID != selected.VMID || ready.Instance != selected.Instance {
		t.Fatalf("retry did not deliver the selected warm instance: %v", err)
	}
}

func TestWarmFallbackRequiresOriginalClaimLease(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx := t.Context()
	faults := &testfixture.SnapshotFaults{}
	service, runtime, guest := testapp.GoldenSupplyFixtureWithFault(t, 1, faults.Check)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	snapshotID := testapp.WarmSnapshot(t, service)
	refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", workflow.Intent{
		Action:     "refill",
		SnapshotID: snapshotID,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Keep an independently admitted reader of the same still-published snapshot.
	faults.Set(func(point string) error {
		if point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	})
	reader, err := service.Provisioning.AdmitClone(ctx, machine.CloneRequest{
		TenantID:   principal.TenantID,
		Key:        "reader",
		SnapshotID: snapshotID,
	})
	if !errors.Is(err, errs.ErrInterrupted) || reader.ID == "" {
		t.Fatalf("admit independent reader: %q, %v", reader.ID, err)
	}
	guest.Before = func(name string, resource loomtypes.Resource) error {
		if name == "activate" && resource.VMID == refill.Result.VMID {
			return errors.New("fixture rejected selected VM")
		}
		return nil
	}
	faults.Set(func(point string) error {
		if point == "admission_before_commit" {
			return errs.ErrInterrupted
		}
		return nil
	})
	claim, err := service.CommandAdmission.Execute(ctx, principal, "claim", workflow.Intent{
		Action:     "claim",
		SnapshotID: snapshotID,
	})
	if !errors.Is(err, errs.ErrInterrupted) || claim.ID == "" {
		t.Fatalf("interrupt fallback after warm retirement: %q, %v", claim.ID, err)
	}
	faults.Set(nil)
	db := service.State.Database()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := machine.ReleaseSnapshotSource(ctx, tx, machine.SourceLease{
		OperationID: claim.ID,
		StepKey:     "warm_claim",
		SnapshotID:  snapshotID,
	}); err != nil {
		t.Fatal(err)
	}
	if err := machine.VerifySnapshotSourceLease(ctx, tx, machine.SourceLease{
		OperationID: reader.ID,
		StepKey:     "resource",
		SnapshotID:  snapshotID,
	}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	counts := func() [3]int {
		t.Helper()
		var vms, costs int
		if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM vms), (SELECT count(*) FROM quota_resources)`).Scan(&vms, &costs); err != nil {
			t.Fatal(err)
		}
		return [3]int{
			vms,
			costs,
			runtime.Count("launch"),
		}
	}
	before := counts()
	if handled, err := service.WarmClaims.Resume(claim.ID); !handled || !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("fallback without claim lease: handled=%v err=%v", handled, err)
	}
	if child, _, err := machine.LoadChildOperation(ctx, db, claim.ID, "fallback"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unexpected fallback link: %q, %v", child.ID, err)
	}
	if id, err := workflow.New(db).OperationIDByTenantKey(ctx, principal.TenantID, claim.ID+":fallback"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unexpected fallback operation: %q, %v", id, err)
	}
	if after := counts(); after != before {
		t.Fatalf("VM rows, quota rows, launches = %v, want %v", after, before)
	}
}

func TestHavenWarmClaimAndFallback(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, fallback := range []bool{
		false,
		true,
	} {
		t.Run(fmt.Sprint(fallback), func(t *testing.T) {
			faults := &testfixture.SnapshotFaults{}
			service, runtime, guest := testapp.GoldenSupplyFixtureWithFault(t, 1, faults.Check)
			principal := auth.Principal{
				TenantID: "tenant",
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			refill, err := service.CommandAdmission.Execute(ctx, principal, "refill", workflow.Intent{
				Action:     "refill",
				SnapshotID: testapp.WarmSnapshot(t, service),
			})
			if err != nil {
				t.Fatal(err)
			}
			runtime.Mu.Lock()
			before := runtime.Counts["launch"]
			runtime.Mu.Unlock()
			if fallback {
				faults.Set(func(point string) error {
					if point == "admission_before_commit" {
						return errs.ErrInterrupted
					}
					return nil
				})
				guest.Before = func(name string, resource loomtypes.Resource) error {
					if name == "activate" && resource.VMID == refill.Result.VMID {
						return fmt.Errorf("explicit rejected warm instance")
					}
					return nil
				}
			}
			command := workflow.Intent{
				Action:     "claim",
				SnapshotID: testapp.WarmSnapshot(t, service),
				Policy: egress.Policy{
					Mode: "none",
				},
			}
			admitted, err := service.CommandAdmission.Execute(ctx, principal, "claim", command)
			if fallback {
				if !errors.Is(err, errs.ErrInterrupted) || workflow.IsTerminal(admitted.Status) {
					t.Fatalf("expected interruption after warm release, got %+v, %v", admitted, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if _, status, err := supply.LoadPoolReservation(ctx, service.State.Database(), refill.ID); err != nil || status == "ready" {
				t.Fatalf("expected retired refill slot, got status %q: %v", status, err)
			}
			if _, err = service.CommandAdmission.Execute(ctx, principal, "unpublish-after-claim", workflow.Intent{
				Action:       "checkpoint_delete",
				CheckpointID: command.SnapshotID,
			}); err != nil {
				t.Fatal(err)
			}
			service = testapp.ReopenCloneService(t, service, service.Options.Backend)
			claimed, err := service.CommandAdmission.Execute(ctx, principal, "claim", command)
			if err != nil || claimed.ID != admitted.ID {
				t.Fatal("claim replay after restart", claimed, err)
			}
			sandbox, err := service.Dataplane.AdmitData(ctx, principal, claimed.Result.SandboxID)
			if err != nil || sandbox.State != "running" || sandbox.ID != refill.Result.SandboxID || (sandbox.VMID == refill.Result.VMID) == fallback {
				t.Fatal(sandbox, refill, err)
			}
			runtime.Mu.Lock()
			after := runtime.Counts["launch"]
			runtime.Mu.Unlock()
			wanted := before
			if fallback {
				wanted++
			}
			if after != wanted {
				t.Fatal("unexpected launches", before, after, wanted)
			}
			db := service.State.Database()
			tx, err := db.BeginTx(ctx, &sql.TxOptions{
				ReadOnly: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			usage, err := tenant.TenantUsage(ctx, tx, principal.TenantID)
			if err != nil || usage.Slots != 1 || usage.StorageMiB != 256 {
				t.Fatal("claimed sandbox has unexpected quota usage", usage, err)
			}
			if err := supply.RequireWarmRetired(ctx, tx, refill.ID); err != nil {
				t.Fatal(err)
			}
			warm, err := (supply.ResourceUsage{}).VMUsers(ctx, tx, refill.Result.VMID)
			if err != nil || warm != 0 {
				t.Fatal("refilled VM still available after claim", warm, err)
			}
			leases, err := machine.SourceLeases(ctx, tx)
			if err != nil || len(leases) != 0 {
				t.Fatal("claim retained snapshot source leases", leases, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			released, err := service.CommandAdmission.Execute(ctx, principal, "release", workflow.Intent{
				Action:    "release",
				SandboxID: sandbox.ID,
			})
			if err != nil {
				reason := service.Workers.State(released.ID).Err
				t.Fatal(released, reason, err)
			}
			if usage, err = tenant.TenantUsage(ctx, db, principal.TenantID); err != nil || usage.Slots != 0 {
				t.Fatal("released sandbox retained a slot", usage, err)
			}
		})
	}
}
