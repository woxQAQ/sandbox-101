package sandbox_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestCloneClaimUnpublishedAfterWarmMiss(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := testapp.GoldenSupplyFixture(t, 0)
	ctx := t.Context()
	db := service.State.Database()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	request := machine.CloneRequest{
		TenantID:   principal.TenantID,
		Key:        "clone",
		SnapshotID: testapp.WarmSnapshot(t, service),
	}
	prepared, err := service.AdmissionPolicy.PrepareCommand(principal, workflow.Intent{
		Action:     "claim",
		SnapshotID: request.SnapshotID,
	})
	if err != nil {
		t.Fatal(err)
	}
	proofs := machine.NewSnapshotProofs(service.State.Directory(), service.Options.Backend)
	source, err := proofs.LoadPublishedRestoreSource(ctx, db, principal.TenantID, request.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	config := source.Snapshot.Manifest.Config
	manifest, err := image.LoadManifest(ctx, db, config.Image)
	if err != nil {
		t.Fatal(err)
	}
	claim := sandbox.ClaimAdmission{
		PreparedCommand: *prepared,
		CallerRole:      workflow.CallerRole(principal),
	}
	spec := sandbox.ProvisionSpec{
		TenantID:   principal.TenantID,
		SnapshotID: request.SnapshotID,
		Image:      config.Image,
		Shape:      config.Shape,
	}
	if _, found, err := service.WarmClaims.TryAdmit(ctx, sandbox.WarmClaimRequest{
		Principal: principal,
		Key:       request.Key,
		Admission: claim,
		Spec:      spec,
		Restore:   source,
	}); err != nil || found {
		t.Fatalf("warm selection before unpublish: found %v, want pool miss: %v", found, err)
	}
	if _, err := service.Lifecycle.AdmitCheckpointDelete(ctx, principal, "unpublish", workflow.Intent{
		Action:       "checkpoint_delete",
		CheckpointID: request.SnapshotID,
	}); err != nil {
		t.Fatal(err)
	}
	// Exhaust the slot budget as well: the clone must first establish that the
	// snapshot still accepts new readers before it can report a capacity error.
	if _, err := db.ExecContext(ctx, "UPDATE tenants SET max_sandboxes=0 WHERE id=?", principal.TenantID); err != nil {
		t.Fatal(err)
	}
	usage, err := tenant.CurrentUsage(ctx, db, principal.TenantID)
	if err != nil {
		t.Fatal(err)
	}
	launches := runtime.Count("launch")
	accepted, err := service.Provisioning.Admit(ctx, sandbox.ProvisionAdmission{
		Request: sandbox.ProvisionRequest{
			TenantID:         principal.TenantID,
			Key:              request.Key,
			Spec:             spec,
			Image:            manifest,
			OperationRequest: machine.NewProvisionOperationRequest(request, &prepared.Command),
		},
		Restore: sandbox.PublishedSnapshot(source),
		Claim:   &claim,
	})
	if !errors.Is(err, errs.ErrNotFound) || accepted.ID != "" {
		t.Fatalf("clone after unpublish: operation %q, error %v, want no operation and not found", accepted.ID, err)
	}
	if id, err := workflow.NewRepository(db).OperationIDByTenantKey(ctx, principal.TenantID, request.Key); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("rejected clone has operation %q, want no row: %v", id, err)
	}
	if got, err := tenant.CurrentUsage(ctx, db, principal.TenantID); err != nil || got != usage {
		t.Fatalf("tenant usage after rejected clone = %+v, want %+v: %v", got, usage, err)
	}
	if got := runtime.Count("launch"); got != launches {
		t.Fatalf("launches after rejected clone = %d, want %d", got, launches)
	}
}

func TestClaimReplayRequiresFrozenCallerIdentity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime := testapp.ColdService(t, func(point string) error {
		if point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	})
	ctx := t.Context()
	request := machine.FreshRequest{
		TenantID: "tenant",
		Image:    testfixture.ColdImage,
		Shape:    testfixture.ColdShape,
		Key:      "bare-provision",
	}
	bare, err := service.Provisioning.AdmitCold(ctx, request)
	if !errors.Is(err, errs.ErrInterrupted) || bare.ID == "" {
		t.Fatalf("expected a committed bare provision, got %v, %v", bare, err)
	}
	// Even an exact match on the frozen resource request cannot replay a bare
	// provision under a different caller role or claim wrapper.
	replayed, err := service.Provisioning.Admit(ctx, sandbox.ProvisionAdmission{
		Request: sandbox.ProvisionRequest{
			TenantID:         request.TenantID,
			Key:              request.Key,
			OperationRequest: machine.NewProvisionOperationRequest(request, nil),
		},
		Claim: &sandbox.ClaimAdmission{
			CallerRole: "root",
		},
	})
	if !errors.Is(err, errs.ErrConflict) || replayed.ID != "" {
		t.Fatalf("claim replay accepted a changed caller identity: id=%q, err=%v, want ErrConflict", replayed.ID, err)
	}
	if worker := service.Workers.State(bare.ID); worker.Active || worker.Completed {
		t.Fatalf("conflicting replay dispatched bare provision worker: %+v", worker)
	}
	replayed, err = service.Provisioning.AdmitCold(ctx, request)
	if err != nil || replayed.ID != bare.ID {
		t.Fatalf("bare replay failed: id=%q, err=%v", replayed.ID, err)
	}
	if step := testutil.AwaitColdWorker(t, service, bare.ID); step.Status != "succeeded" || runtime.Count("launch") != 1 {
		t.Fatalf("bare replay ended in %s with %d launches", step.Status, runtime.Count("launch"))
	}
}

func TestHavenSupplySlotBudgets(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, budget := range []tenant.SlotBudget{
		{
			Kind:  "sandbox_slot",
			Units: 1,
		},
		{
			Kind:  "build_slot",
			Units: 1,
		},
		{
			Kind:  "sandbox_slot",
			Units: 0,
		},
	} {
		t.Run(fmt.Sprintf("%s-%d", budget.Kind, budget.Units), func(t *testing.T) {
			service, _ := testapp.ColdService(t, nil)
			ctx := context.Background()
			imageManifest, err := image.LoadManifest(ctx, service.State.Database(), testfixture.ColdImage)
			if err != nil {
				t.Fatal(err)
			}
			request := machine.FreshRequest{
				TenantID: "tenant",
				Key:      "supply",
				Image:    testfixture.ColdImage,
				Shape:    testfixture.ColdShape,
			}
			operationRequest := machine.NewProvisionOperationRequest(request, nil)
			operation, err := service.Provisioning.Admit(ctx, sandbox.ProvisionAdmission{
				Request: sandbox.ProvisionRequest{
					TenantID:         "tenant",
					Key:              request.Key,
					OperationRequest: operationRequest,
					Spec: sandbox.ProvisionSpec{
						TenantID: "tenant",
						Image:    testfixture.ColdImage,
						Shape:    testfixture.ColdShape,
					},
					Image: imageManifest,
				},
				Target: &sandbox.ProvisionTarget{
					Budget: &budget,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			source := testutil.AwaitColdWorker(t, service, operation.ID)
			if source.Status != "succeeded" || source.Input.SlotBudget != budget {
				t.Fatal(source)
			}
			var kindSlots, totalSlots, diskStorage int64
			if err = service.State.Database().QueryRow(
				"SELECT COALESCE(SUM(CASE WHEN kind=? THEN sandbox_slots ELSE 0 END),0), COALESCE(SUM(sandbox_slots),0), COALESCE(SUM(CASE WHEN kind='vm_disk' THEN storage_mib ELSE 0 END),0) FROM quota_resources WHERE tenant_id='tenant'",
				budget.Kind,
			).Scan(&kindSlots, &totalSlots, &diskStorage); err != nil || kindSlots != budget.Units || totalSlots != budget.Units || diskStorage != testfixture.ColdShape.DiskMiB {
				t.Fatalf("quota accounting diverged: kindSlots=%d totalSlots=%d diskStorage=%d err=%v", kindSlots, totalSlots, diskStorage, err)
			}
			release, err := service.VMReclamation.AdmitRelease(ctx, machine.ReleaseRequest{
				TenantID:  "tenant",
				Key:       "release",
				SandboxID: operation.Result.SandboxID,
			})
			if err != nil {
				t.Fatal(err)
			}
			released := testutil.AwaitColdWorker(t, service, release.ID)
			if released.Status != "succeeded" {
				t.Fatal(released)
			}
			var remaining int
			if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM quota_resources WHERE tenant_id='tenant'").Scan(&remaining); err != nil || remaining != 0 {
				t.Fatal(remaining, err)
			}
		})
	}
}
