package sandbox_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestRollbackRestoreRequiresParentSourceLease(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, tc := range []struct {
		name      string
		unpublish bool
		change    string
	}{
		{
			name:      "retained after unpublication",
			unpublish: true,
		},
		{
			name: "retired while still published",
			change: `DELETE FROM snapshot_source_leases
						WHERE operation_id=:parent AND step_key='lifecycle' AND snapshot_id=:snapshot`,
		},
		{
			name:      "held by checkpoint after unpublication",
			unpublish: true,
			change: `UPDATE snapshot_source_leases SET operation_id=:checkpoint
						WHERE operation_id=:parent AND step_key='lifecycle' AND snapshot_id=:snapshot`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			backend := &rollbackPreflightBackend{}
			service, _, _, _ := testapp.SandboxFixtureWithBackend(t, func(point string) error {
				if point == "stop_admitted" {
					return errs.ErrInterrupted
				}
				return nil
			}, func(runtime *testfixture.ColdRuntime) loomtypes.Backend {
				backend.Backend = testfixture.GenerationBackend(runtime)
				return backend
			})
			principal := auth.Principal{
				TenantID: "tenant",
			}
			claim := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "claim", nil, egress.Policy{
				Mode: "none",
			})
			sandboxID := claim.Result.SandboxID
			checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", workflow.Intent{
				Action:    "checkpoint",
				SandboxID: sandboxID,
			})
			if err != nil {
				t.Fatal(err)
			}
			parent, err := service.Lifecycle.AdmitRollback(ctx, principal, "rollback", workflow.Intent{
				Action:       "rollback",
				SandboxID:    sandboxID,
				CheckpointID: checkpoint.Result.CheckpointID,
			})
			if !errors.Is(err, errs.ErrInterrupted) || parent.ID == "" {
				t.Fatalf("rollback admission = %q, want interrupted parent: %v", parent.ID, err)
			}
			if tc.unpublish {
				if _, err := service.Lifecycle.AdmitCheckpointDelete(ctx, principal, "unpublish", workflow.Intent{
					Action:       "checkpoint_delete",
					CheckpointID: checkpoint.Result.CheckpointID,
				}); err != nil {
					t.Fatal(err)
				}
			}
			db := service.State.Database()
			if tc.change != "" {
				backend.preflight = func() error {
					result, err := db.ExecContext(ctx, tc.change,
						sql.Named("parent", parent.ID), sql.Named("snapshot", checkpoint.Result.SnapshotID), sql.Named("checkpoint", checkpoint.ID))
					if err != nil {
						return err
					}
					return store.RequireOne(result.RowsAffected())
				}
			}
			_, err = service.Lifecycle.Resume(parent.ID)
			if tc.change == "" {
				if err != nil {
					t.Fatal(err)
				}
				child, status, err := machine.LoadChildOperation(ctx, db, parent.ID, "restore")
				if err != nil || status != "succeeded" {
					t.Fatalf("restore child %q status = %q, want succeeded: %v", child.ID, status, err)
				}
				return
			}
			if !errors.Is(err, errs.ErrManualRecovery) {
				t.Fatalf("rollback with damaged lease = %v, want manual recovery", err)
			}
			if child, _, err := machine.LoadChildOperation(ctx, db, parent.ID, "restore"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("restore child = %+v, want no link: %v", child, err)
			}
			if id, err := workflow.New(db).OperationIDByTenantKey(ctx, principal.TenantID, parent.ID+":restore"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("restore operation = %q, want no admission: %v", id, err)
			}
		})
	}
}

func TestHavenRestorePeakQuotaPreservesIntegerBoundary(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, request, prior := testapp.TargetSetup(t)
	ctx := context.Background()
	var charged int64
	if err := service.State.Database().QueryRowContext(ctx, "SELECT SUM(storage_mib) FROM quota_resources WHERE tenant_id=?", request.TenantID).Scan(&charged); err != nil {
		t.Fatal(err)
	}
	// An independently retained charge places the tenant one unit above the
	// exact integer range of float64. Admission must retain that last unit.
	const total int64 = 1<<53 + 1
	if err := tenant.AddCost(ctx, service.State.Database(), tenant.Cost{
		CostIdentity: tenant.CostIdentity{
			TenantID:        request.TenantID,
			Kind:            "pending_storage",
			Key:             "fixture-peak-charge",
			SourceOperation: prior.OperationID,
		},
		StorageMiB: total - charged,
	}); err != nil {
		t.Fatal(err)
	}
	root := auth.Principal{
		Root:     true,
		TenantID: "root",
	}
	tenantRecord := types.Tenant{
		ID:            request.TenantID,
		Token:         "unused-quota-boundary-fixture",
		MaxSandboxes:  16,
		MaxStorageMiB: total + prior.Input.Resource.Config.Shape.DiskMiB - 1,
	}
	if _, err := service.Tenants.PutTenant(ctx, root, tenantRecord); err != nil {
		t.Fatal(err)
	}
	accepted, err := service.Provisioning.AdmitRestore(ctx, request)
	if err == nil || !strings.Contains(err.Error(), "restore tenant peak quota exhausted") || accepted.ID != "" {
		t.Fatal("restore rounded away retained storage", accepted, err)
	}
	var operations, generations int
	if err = service.State.Database().QueryRowContext(ctx, "SELECT (SELECT COUNT(*) FROM operations WHERE scope_kind='tenant' AND scope_id=? AND idem_key=?),(SELECT COUNT(*) FROM vm_generations WHERE vm_id=?)", request.TenantID, request.Key, prior.Candidate).Scan(&operations, &generations); err != nil || operations != 0 || generations != 1 {
		t.Fatal("rejected quota admission changed generation custody", operations, generations, err)
	}
	tenantRecord.MaxStorageMiB++
	if _, err = service.Tenants.PutTenant(ctx, root, tenantRecord); err != nil {
		t.Fatal(err)
	}
	accepted, err = service.Provisioning.AdmitRestore(ctx, request)
	if err != nil {
		t.Fatal("exact quota boundary was rejected", err)
	}
	if step := testutil.AwaitColdWorker(t, service, accepted.ID); step.Status != "succeeded" {
		t.Fatal("accepted restore failed", step.State)
	}
}

type rollbackPreflightBackend struct {
	loomtypes.Backend

	preflight func() error
}

func (b *rollbackPreflightBackend) ValidateHostConfig(ctx context.Context, config loomtypes.Config) error {
	if b.preflight != nil {
		return b.preflight()
	}
	return b.Backend.ValidateHostConfig(ctx, config)
}
