package sandbox_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/types"
)

func TestHavenForkBatchSourcesAndDelivery(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", map[string]types.EnvVar{
		"SOURCE_ONLY": {
			Value: "not-inherited",
		},
	}, egress.Policy{
		Mode: "none",
	})
	// One owned source transitions running -> paused -> checkpoint. Each case
	// retires its branches through Haven, preserving the source and its slot.
	for _, kind := range []string{
		"running",
		"paused",
		"checkpoint",
	} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			command := operation.Intent{
				Action:    "fork",
				SandboxID: source.Result.SandboxID,
				Count:     3,
			}
			if kind == "paused" {
				if _, err := service.CommandAdmission.Execute(ctx, principal, "pause-source", operation.Intent{
					Action:    "pause",
					SandboxID: source.Result.SandboxID,
				}); err != nil {
					t.Fatal(err)
				}
			}
			if kind == "checkpoint" {
				captures, launches := runtime.Count("capture"), runtime.Count("launch")
				checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint-source", operation.Intent{
					Action:    "checkpoint",
					SandboxID: source.Result.SandboxID,
				})
				if err != nil {
					t.Fatal(err)
				}
				if runtime.Count("capture") != captures || runtime.Count("launch") != launches {
					t.Fatal("paused checkpoint captured or woke its source")
				}
				command.SandboxID = ""
				command.CheckpointID = checkpoint.Result.CheckpointID
				command.Policy = egress.Policy{
					Mode: "none",
				}
			}
			before := runtime.Count("capture")
			acceptedOperation, err := service.CommandAdmission.Execute(ctx, principal, "fork-batch:"+kind, command)
			if err != nil {
				reason := service.Workers.State(acceptedOperation.ID).Err
				t.Fatal(acceptedOperation, err, reason)
			}
			view, err := service.OperationViews.Get(ctx, principal, acceptedOperation.ID)
			if err != nil || len(view.Result.Sandboxes) != 3 || view.Result.Sandbox != nil || len(view.Result.Tokens) != 3 || len(view.IDs) != 3 {
				t.Fatal(view, err)
			}
			// The published command shows the admitted business view: the
			// policy inherited from the source sandbox, not the raw omission.
			if view.Command.Policy.Mode != "none" {
				t.Fatalf("published fork command lost the inherited policy: %+v", view.Command.Policy)
			}
			if kind == "running" && runtime.Count("capture") != before+1 {
				t.Fatal("running batch did not share exactly one capture")
			}
			if kind != "running" && runtime.Count("capture") != before {
				t.Fatal("existing snapshot was captured again")
			}
			seen := map[string]bool{}
			for _, sandbox := range view.Result.Sandboxes {
				if sandbox.State != "running" || sandbox.TenantID != "tenant" || seen[sandbox.ID] || sandbox.TTLSeconds != 300 {
					t.Fatal(sandbox)
				}
				seen[sandbox.ID] = true
				ready, err := service.Dataplane.AdmitData(ctx, principal, sandbox.ID)
				if err != nil || len(ready.Env) != 0 || ready.Policy.Mode != "none" {
					t.Fatal("fork inherited source environment or lost source policy", ready, err)
				}
			}
			replay, err := service.Forks.AdmitFork(ctx, principal, "fork-batch:"+kind, command)
			if err != nil || replay.ID != acceptedOperation.ID {
				t.Fatal(replay, err)
			}
			var slots int
			if err = service.State.Database().QueryRow("SELECT SUM(sandbox_slots) FROM quota_resources WHERE tenant_id='tenant'").Scan(&slots); err != nil || slots != 4 {
				t.Fatal(slots, err)
			}
			for _, id := range acceptedOperation.Result.SandboxIDs {
				if _, err = service.CommandAdmission.Execute(ctx, principal, "retire:"+id, operation.Intent{
					Action:    "release",
					SandboxID: id,
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err = service.State.Database().QueryRow("SELECT SUM(sandbox_slots) FROM quota_resources WHERE tenant_id='tenant'").Scan(&slots); err != nil || slots != 1 {
				t.Fatal("batch retirement changed the source slot", slots, err)
			}
		})
	}
}

func TestHavenForkBatchCompensatesFailedBirth(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	var failed atomic.Bool
	runtime.Before = func(name string, resource loomtypes.Resource) error {
		if name == "boot" && resource.VMID != source.Result.VMID && !failed.Swap(true) {
			return fmt.Errorf("owned branch boot fault")
		}
		return nil
	}
	faults.Set(func(point string) error {
		if point == "fork_completion_before_commit" {
			return errs.ErrInterrupted
		}
		return nil
	})
	batch := operation.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     2,
		Policy: egress.Policy{
			Mode: "none",
		},
	}
	parent, err := service.CommandAdmission.Execute(ctx, principal, "failed-batch", batch)
	if !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal("expected interrupted compensation", parent.ID, err)
	}
	t.Run("truncated progress retains branch custody", func(t *testing.T) {
		tx, err := service.State.Database().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = tx.Rollback()
		}()
		group, err := sandbox.LoadForkInTx(ctx, tx, parent.ID)
		if err != nil || group.State.Phase != "compensating" || group.State.Batch == nil || len(group.State.Batch.Branches) != batch.Count {
			t.Fatal("expected the allocated batch in compensation", group.State, err)
		}
		if _, err = tx.ExecContext(ctx, `UPDATE operation_steps SET progress=json_set(progress,'$.child_count',0)
			WHERE operation_id=? AND step_key='fork_group'`, parent.ID); err != nil {
			t.Fatal(err)
		}
		if _, err = sandbox.LoadForkInTx(ctx, tx, parent.ID); !errors.Is(err, errs.ErrManualRecovery) {
			t.Fatal("truncated progress hid allocated branch links", err)
		}
	})
	faults.Set(nil)
	acceptedOperation, err := service.CommandAdmission.Execute(ctx, principal, "failed-batch", batch)
	if err == nil || acceptedOperation.Status != "failed" {
		reason := service.Workers.State(acceptedOperation.ID).Err
		t.Fatal(acceptedOperation, err, reason)
	}
	for _, id := range acceptedOperation.Result.SandboxIDs {
		sandbox, err := service.Catalog.Get(ctx, principal, id)
		if err != nil || sandbox.State != "terminated" || sandbox.VMID != "" {
			t.Fatal("batch failure retained a delivered branch", sandbox, err)
		}
	}
	var slots, vms int
	if err = service.State.Database().QueryRow("SELECT (SELECT SUM(sandbox_slots) FROM quota_resources),(SELECT COUNT(*) FROM vms)").Scan(&slots, &vms); err != nil || slots != 1 || vms != 1 {
		t.Fatal("compensation retired unproven or unrelated responsibility", slots, vms, err)
	}
}

func TestHavenForkCompensationReopensOriginalRetirements(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, boundary := range []string{
		"discard_completion_before_commit",
		"release_admitted",
	} {
		t.Run(boundary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			faults := &testfixture.SnapshotFaults{}
			service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			source := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "source", nil, egress.Policy{
				Mode: "none",
			})
			var failed, interrupted atomic.Bool
			runtime.Before = func(name string, resource loomtypes.Resource) error {
				if name == "boot" && resource.VMID != source.Result.VMID && !failed.Swap(true) {
					return errors.New("branch boot fault")
				}
				return nil
			}
			faults.Set(func(point string) error {
				if point == boundary {
					interrupted.Store(true)
					return errs.ErrInterrupted
				}
				return nil
			})
			parent, err := service.CommandAdmission.Execute(ctx, principal, "partial", operation.Intent{
				Action:    "fork",
				SandboxID: source.Result.SandboxID,
				Count:     2,
			})
			if !errors.Is(err, errs.ErrInterrupted) || !interrupted.Load() {
				t.Fatal("did not reach retirement boundary", err)
			}
			db := service.State.Database()
			group, err := sandbox.LoadFork(ctx, db, parent.ID)
			if err != nil || group.State.Phase != "compensating" || group.State.Batch == nil {
				t.Fatal("lost allocated compensation", group.State, err)
			}
			var role, childID string
			err = db.QueryRowContext(ctx, `SELECT step_key, child_operation_id FROM operation_steps
				WHERE operation_id=? AND step_key LIKE 'link:retire:%' AND status='pending'`, parent.ID).Scan(&role, &childID)
			if err != nil {
				t.Fatal("expected the interrupted retirement link", err)
			}
			faults.Set(nil)
			service = testapp.ReopenCloneServiceWithFault(t, service, service.Options.Backend, faults.Check)
			result, err := service.OperationMonitor.Wait(ctx, principal, parent.ID)
			if !result.IsTerminalFailure(err) {
				t.Fatal("fork did not finish compensation", result, err, service.Workers.State(parent.ID).Err)
			}
			child, status, err := machine.LoadChildOperation(ctx, service.State.Database(), parent.ID, strings.TrimPrefix(role, "link:"))
			if err != nil || child.ID != childID || status != "succeeded" {
				t.Fatal("restart replaced or lost the original retirement", child, status, err)
			}
			for _, branch := range group.State.Batch.Branches {
				record, err := service.Catalog.Get(ctx, principal, branch.Target.ID)
				if err != nil || record.State != "terminated" || record.VMID != "" || record.Instance != "" {
					t.Fatal("branch retained a VM binding", record, err)
				}
			}
		})
	}
}

func TestHavenForkBatchReopensFrozenTargets(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	checkpoint, err := service.CommandAdmission.Execute(context.Background(), principal, "checkpoint", operation.Intent{
		Action:    "checkpoint",
		SandboxID: source.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Reuse the same immutable source across independently keyed admissions and
	// real store closes. Completed targets retire before the next interruption.
	fixtureOwner := t
	for _, boundary := range []string{
		"fork_admitted",
		"fork_capture_before_commit",
		"fork_allocation_before_commit",
		"fork_allocated",
		"activation_completion_before_commit",
		"fork_completion_before_commit",
	} {
		t.Run(boundary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			faultErr := errs.ErrInterrupted
			if boundary == "fork_allocated" {
				faultErr = errs.ErrExhausted // An error after commit cannot refuse the committed branches.
			}
			faults.Set(func(point string) error {
				if point == boundary {
					return faultErr
				}
				return nil
			})
			command := operation.Intent{
				Action:       "fork",
				CheckpointID: checkpoint.Result.CheckpointID,
				Count:        2,
				Policy: egress.Policy{
					Mode: "none",
				},
			}
			if boundary == "fork_capture_before_commit" {
				command.CheckpointID = ""
				command.SandboxID = source.Result.SandboxID
			}
			acceptedOperation, err := service.Forks.AdmitFork(ctx, principal, "restart-batch:"+boundary, command)
			if acceptedOperation.ID == "" {
				t.Fatal(err)
			}
			if boundary == "fork_admitted" {
				if !errors.Is(err, errs.ErrInterrupted) {
					t.Fatal(err)
				}
			} else {
				if _, err = service.OperationMonitor.Wait(ctx, principal, acceptedOperation.ID); !errors.Is(err, faultErr) {
					t.Fatal(err)
				}
			}
			expected := append([]string(nil), acceptedOperation.Result.SandboxIDs...)
			var committed []sandbox.ForkBranch
			var originalDeadline time.Time
			switch boundary {
			case "fork_allocated", "activation_completion_before_commit", "fork_completion_before_commit":
				group, err := sandbox.LoadFork(ctx, service.State.Database(), acceptedOperation.ID)
				if err != nil || group.State.Phase != "allocated" || group.State.Batch == nil || len(group.State.Batch.Branches) != command.Count {
					t.Fatal("post-commit fault lost allocated children", group.State, err)
				}
				committed = group.State.Batch.Branches
				for index, branch := range committed {
					if branch.Role != fmt.Sprintf("branch:%d", index) || branch.Target.ID != expected[index] {
						t.Fatalf("unexpected branch %d for target %s: %+v", index, expected[index], branch)
					}
					if boundary == "activation_completion_before_commit" {
						testutil.WaitFixtureWorker(t, service, branch.Child.ID)
						if worker := service.Workers.State(branch.Child.ID); !errors.Is(worker.Err, errs.ErrInterrupted) {
							t.Fatalf("branch %s did not stop at activation: %+v", branch.Child.ID, worker)
						}
					}
				}
			}
			if boundary == "fork_completion_before_commit" {
				child, err := operation.LoadTerminalView(ctx, service.State.Database(), committed[0].Child.ID)
				if err != nil || child.Result.Sandbox == nil {
					t.Fatal(child, err)
				}
				originalDeadline = child.Result.Sandbox.Deadline
				if _, err = service.CommandAdmission.Execute(ctx, principal, "renew-before-group-completion", operation.Intent{
					Action:     "renew",
					SandboxID:  expected[0],
					TTLSeconds: 120,
				}); err != nil {
					t.Fatal(err)
				}
			}
			faults.Set(nil)
			service = testapp.ReopenCloneServiceWithFault(fixtureOwner, service, service.Options.Backend, faults.Check)
			result, err := service.OperationMonitor.Wait(ctx, principal, acceptedOperation.ID)
			if err != nil || result.Status != "succeeded" || !slices.Equal(expected, result.Result.SandboxIDs) {
				reason := service.Workers.State(acceptedOperation.ID).Err
				t.Fatal("reopen changed batch targets or lost completion", result, err, reason)
			}
			view, err := service.OperationViews.Get(ctx, principal, acceptedOperation.ID)
			if err != nil || len(view.Result.Sandboxes) != 2 {
				t.Fatal(view, err)
			}
			if committed != nil {
				group, err := sandbox.LoadFork(ctx, service.State.Database(), acceptedOperation.ID)
				if err != nil || group.State.Batch == nil || !reflect.DeepEqual(group.State.Batch.Branches, committed) {
					t.Fatal("restart changed the committed branches", group.State, err)
				}
				for index, branch := range committed {
					if view.Result.Sandboxes[index].ID != branch.Target.ID || view.Result.Sandboxes[index].VMID != branch.Child.Candidate {
						t.Fatalf("restart delivered a different sandbox for %s: %+v", branch.Role, view.Result.Sandboxes[index])
					}
				}
			}
			if !originalDeadline.IsZero() && !view.Result.Sandboxes[0].Deadline.Equal(originalDeadline) {
				t.Fatal("parent recomputed a historical branch from the renewed lease")
			}
			for _, id := range expected {
				if _, err = service.CommandAdmission.Execute(ctx, principal, "retire:"+id, operation.Intent{
					Action:    "release",
					SandboxID: id,
				}); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestHavenForkAllocationRequiresParentSourceLease(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx := t.Context()
	faults := &testfixture.SnapshotFaults{}
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	db := service.State.Database()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", operation.Intent{
		Action:    "checkpoint",
		SandboxID: source.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	faults.Set(func(point string) error {
		if point == "fork_admitted" {
			return errs.ErrInterrupted
		}
		return nil
	})
	command := operation.Intent{
		Action:       "fork",
		CheckpointID: checkpoint.Result.CheckpointID,
		Count:        2,
	}
	// Another reader keeps this exact publication pinned during the retry.
	if _, err := service.Forks.AdmitFork(ctx, principal, "other", command); !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal("admitting the other reader", err)
	}
	batch, err := service.Forks.AdmitFork(ctx, principal, "batch", command)
	if !errors.Is(err, errs.ErrInterrupted) || batch.ID == "" {
		t.Fatal(batch, err)
	}
	retired, err := db.ExecContext(ctx, `DELETE FROM snapshot_source_leases
		WHERE operation_id=? AND step_key='fork_group' AND snapshot_id=?`, batch.ID, command.CheckpointID)
	if err != nil {
		t.Fatal(err)
	}
	if total, err := retired.RowsAffected(); err != nil || total != 1 {
		t.Fatal("retiring the batch source lease", total, err)
	}
	if handled, err := service.Forks.Resume(batch.ID); !handled || !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatal("resuming without the original parent lease", handled, err)
	}
	var phase string
	var links, forecasts int
	err = db.QueryRowContext(ctx, `SELECT g.phase,
		(SELECT COUNT(*) FROM operation_steps WHERE operation_id=g.operation_id AND step_key LIKE 'link:branch:%'),
		(SELECT COUNT(*) FROM quota_resources WHERE source_operation_id=g.operation_id AND kind='pending_storage')
		FROM operation_steps g WHERE g.operation_id=? AND g.step_key='fork_group' AND g.host_bytes>0`, batch.ID).Scan(&phase, &links, &forecasts)
	if err != nil || phase != "captured" || links != 0 || forecasts != 1 || runtime.Count("launch") != 1 {
		t.Fatal("missing lease changed the batch", phase, links, forecasts, err)
	}
}

func TestHavenForkRejectsMisboundBranchesBeforeDispatch(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, damage := range []string{
		"swapped_roles",
		"foreign_child",
		"wrong_candidate",
		"replaced_placement",
	} {
		t.Run(damage, func(t *testing.T) {
			ctx := t.Context()
			faults := &testfixture.SnapshotFaults{}
			service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
			db := service.State.Database()
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			source := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "source", nil, egress.Policy{
				Mode: "none",
			})
			checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", operation.Intent{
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
			allocate := func(key string) sandbox.ForkStep {
				t.Helper()
				parent, err := service.CommandAdmission.Execute(ctx, principal, key, operation.Intent{
					Action:       "fork",
					CheckpointID: checkpoint.Result.CheckpointID,
					Count:        2,
				})
				if !errors.Is(err, errs.ErrInterrupted) {
					t.Fatalf("expected interruption after allocation of %s: %v", key, err)
				}
				group, err := sandbox.LoadFork(ctx, db, parent.ID)
				if err != nil || group.State.Phase != "allocated" || group.State.Batch == nil || len(group.State.Batch.Branches) != 2 {
					t.Fatal("expected two committed branches", group.State, err)
				}
				return group
			}
			group := allocate("parent")
			branches := group.State.Batch.Branches
			children := []machine.ChildOperation{
				branches[0].Child,
				branches[1].Child,
			}
			links := slices.Clone(children)
			switch damage {
			case "swapped_roles":
				links[0], links[1] = links[1], links[0]
			case "foreign_child":
				foreign := allocate("other parent")
				links[1] = foreign.State.Batch.Branches[1].Child
				children = append(children, links[1])
			case "wrong_candidate":
				links[1].Candidate = links[0].Candidate
			case "replaced_placement":
				if err := testutil.RequireWrite(db.ExecContext(ctx, `UPDATE sandboxes SET creation_epoch=? WHERE id=?`, branches[0].Target.Birth.Epoch, branches[1].Target.ID)); err != nil {
					t.Fatal(err)
				}
			}
			// Keep each link checksum valid so only its binding to this branch can reject it.
			for index, child := range links {
				result, err := db.ExecContext(ctx, `UPDATE operation_steps SET child_operation_id=?, candidate_resource_id=?, input_hash=?
					WHERE operation_id=? AND step_key=?`, child.ID, child.Candidate, operation.Digest(operation.Encode(child)), group.OperationID, "link:"+branches[index].Role)
				if err != nil {
					t.Fatal(err)
				}
				if count, err := result.RowsAffected(); err != nil || count != 1 {
					t.Fatal("updating branch link", count, err)
				}
			}
			faults.Set(nil)
			if handled, err := service.Forks.Resume(group.OperationID); !handled || !errors.Is(err, errs.ErrManualRecovery) {
				t.Fatalf("resume accepted %s: handled=%v err=%v", damage, handled, err)
			}
			for _, child := range children {
				if err := service.Provisioning.Resume(child.ID); !errors.Is(err, errs.ErrInterrupted) {
					t.Fatalf("standalone resume of pending fork child %s: %v", child.ID, err)
				}
				if err := service.Reconcile.Dispatch(child.ID); err != nil {
					t.Fatal("scheduling unfinished child", child.ID, err)
				}
				if worker := service.Workers.State(child.ID); worker.Active || worker.Completed {
					t.Fatalf("dispatched child %s with %s: %+v", child.ID, damage, worker)
				}
			}
			var retained int
			err = db.QueryRowContext(ctx, `SELECT count(*) FROM operation_steps g JOIN operations o ON o.id=g.operation_id
				JOIN snapshot_source_leases l ON l.operation_id=g.operation_id AND l.step_key=g.step_key
				WHERE g.operation_id=? AND g.step_key='fork_group' AND g.phase='allocated' AND o.publication IS NULL
				AND l.snapshot_id=?`, group.OperationID, checkpoint.Result.CheckpointID).Scan(&retained)
			if err != nil || retained != 1 || runtime.Count("launch") != 1 {
				t.Fatal("rejected resume changed the parent, its lease or VM launches", retained, runtime.Count("launch"), err)
			}
			// Startup also enumerates unfinished children independently of the parent.
			options := service.Options
			options.Initialize = false
			if err := service.Close(ctx); err != nil {
				t.Fatal(err)
			}
			opened, err := application.Open(options)
			if opened != nil {
				_ = opened.Close(ctx)
			}
			if !errors.Is(err, store.ErrRecovery) || runtime.Count("launch") != 1 {
				t.Fatal("startup with damaged branch links", damage, runtime.Count("launch"), err)
			}
		})
	}
}

func TestHavenForkResumeRejectsCorruptProof(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, phase := range []string{
		"allocated",
		"compensating",
	} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			faults := &testfixture.SnapshotFaults{}
			service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
			db := service.State.Database()
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			source := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "source", nil, egress.Policy{
				Mode: "none",
			})
			if handled, err := service.Forks.Resume(source.ID); handled || err != nil {
				t.Fatalf("fork route for source claim: handled=%v, err=%v", handled, err)
			}
			command := operation.Intent{
				Action:    "fork",
				SandboxID: source.Result.SandboxID,
				Count:     1,
			}
			boundary := "fork_allocated"
			faults.Set(func(point string) error {
				if point == boundary {
					return errs.ErrInterrupted
				}
				return nil
			})
			// A second fork of the same source supplies a genuine but unrelated publication.
			foreign, err := service.CommandAdmission.Execute(ctx, principal, "foreign", command)
			if !errors.Is(err, errs.ErrInterrupted) {
				t.Fatal("foreign fork did not stop after allocation", err)
			}
			other, err := sandbox.LoadFork(ctx, db, foreign.ID)
			if err != nil || other.State.Phase != "allocated" || other.State.Snapshot == nil {
				t.Fatal("missing foreign capture publication", err)
			}
			if phase == "compensating" {
				boundary = "fork_completion_before_commit"
				runtime.Before = func(name string, _ loomtypes.Resource) error {
					if name == "boot" {
						return errors.New("branch boot failure")
					}
					return nil
				}
			}
			parent, err := service.CommandAdmission.Execute(ctx, principal, "parent", command)
			if !errors.Is(err, errs.ErrInterrupted) {
				t.Fatal("fork did not reach the requested boundary", err)
			}
			group, err := sandbox.LoadFork(ctx, db, parent.ID)
			if err != nil || group.State.Phase != phase || group.State.Batch == nil || len(group.State.Batch.Branches) != 1 || group.State.Snapshot == nil {
				t.Fatal("expected an allocated branch and its capture publication", group.State, err)
			}
			captureID := group.State.Snapshot.CaptureOperation
			check := func(name, query string, args ...any) {
				t.Run(name, func(t *testing.T) {
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						t.Fatal(err)
					}
					defer func() {
						_ = tx.Rollback()
					}()
					result, err := tx.ExecContext(ctx, query, args...)
					if err != nil {
						t.Fatal(err)
					}
					if n, err := result.RowsAffected(); n != 1 || err != nil {
						t.Fatalf("corrupted %d proof rows, want one: %v", n, err)
					}
					if _, err = sandbox.LoadForkInTx(ctx, tx, parent.ID); !errors.Is(err, errs.ErrManualRecovery) {
						t.Fatalf("loading damaged fork returned %v, want manual recovery", err)
					}
				})
			}
			const changeRoot = `UPDATE operation_steps SET phase=?, status=? WHERE operation_id=? AND step_key='fork_group'`
			check("active_phase_with_terminal_status", changeRoot, phase, "succeeded", parent.ID)
			check("complete_phase_with_running_status", changeRoot, "complete", "running", parent.ID)
			check("failed_phase_with_running_status", changeRoot, "failed", "running", parent.ID)
			check("interrupted_phase", changeRoot, "interrupted", "running", parent.ID)
			const changeLinkStatus = `UPDATE operation_steps SET status=? WHERE operation_id=? AND step_key='link:branch:0'`
			check("running_branch_link", changeLinkStatus, "running", parent.ID)
			if phase == "allocated" {
				check("premature_branch_receipt", changeLinkStatus, "succeeded", parent.ID)
			} else {
				check("missing_branch_receipt", changeLinkStatus, "pending", parent.ID)
			}
			const removeStep = `DELETE FROM operation_steps WHERE operation_id=? AND step_key=?`
			check("missing_capture_link", removeStep, parent.ID, "link:capture")
			check("missing_capture_witness", `UPDATE operation_steps SET expected_instance='' WHERE operation_id=? AND step_key='link:capture'`, parent.ID)
			check("missing_branch_link", removeStep, parent.ID, "link:branch:0")
			check("missing_capture_step", removeStep, captureID, "capture")
			check("missing_publication", `UPDATE operation_steps SET progress=json_remove(progress,'$.capture_operation_id','$.publication_hash') WHERE operation_id=? AND step_key='fork_group'`, parent.ID)
			for _, field := range []string{
				"capture_operation_id",
				"publication_hash",
			} {
				check("missing_"+field, `UPDATE operation_steps SET progress=json_remove(progress,?) WHERE operation_id=? AND step_key='fork_group'`, "$."+field, parent.ID)
			}
			check("truncated_publication", `UPDATE operation_steps SET progress=json_remove(progress,'$.files."ch/memory-ranges"') WHERE operation_id=? AND step_key='capture'`, captureID)
			check("foreign_publication", `UPDATE operation_steps SET progress=json_set(progress,'$.capture_operation_id',?,'$.publication_hash',?) WHERE operation_id=? AND step_key='fork_group'`,
				other.State.Snapshot.CaptureOperation, operation.Digest(operation.Encode(other.State.Snapshot)), parent.ID)
			t.Run("foreign_capture_link_and_publication", func(t *testing.T) {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					_ = tx.Rollback()
				}()
				// The replacement link and publication agree with each other, but
				// belong to another fork of the very same source generation.
				if _, err = tx.ExecContext(ctx, `UPDATE operation_steps SET (input_hash, candidate_resource_id, child_operation_id) =
					(SELECT input_hash, candidate_resource_id, child_operation_id FROM operation_steps WHERE operation_id=? AND step_key='link:capture')
					WHERE operation_id=? AND step_key='link:capture'`, foreign.ID, parent.ID); err != nil {
					t.Fatal(err)
				}
				if _, err = tx.ExecContext(ctx, `UPDATE operation_steps SET progress=json_set(progress,'$.capture_operation_id',?,'$.publication_hash',?)
					WHERE operation_id=? AND step_key='fork_group'`, other.State.Snapshot.CaptureOperation, operation.Digest(operation.Encode(other.State.Snapshot)), parent.ID); err != nil {
					t.Fatal(err)
				}
				if _, err = sandbox.LoadForkInTx(ctx, tx, parent.ID); !errors.Is(err, errs.ErrManualRecovery) {
					t.Fatal("fork accepted another parent's completed capture", err)
				}
			})
			for _, flag := range []string{
				"captured",
				"materialized",
				"artifacts_synced",
			} {
				check("missing_"+flag, `UPDATE operation_steps SET progress=json_remove(progress,?) WHERE operation_id=? AND step_key='capture'`, "$."+flag, captureID)
			}

			// Commit one missing dependency so Resume must distinguish it from a missing fork_group.
			link := "link:capture"
			if phase == "compensating" {
				link = "link:branch:0"
			}
			if _, err = db.ExecContext(ctx, removeStep, parent.ID, link); err != nil {
				t.Fatal(err)
			}
			faults.Set(nil)
			launches := runtime.Count("launch")
			if handled, err := service.Forks.Resume(parent.ID); !handled || !errors.Is(err, errs.ErrManualRecovery) {
				t.Fatalf("fork route with missing %s: handled=%v, err=%v, want manual recovery", link, handled, err)
			}
			var retained int
			if err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM operations o
				JOIN operation_steps g ON g.operation_id=o.id AND g.step_key='fork_group'
				JOIN snapshot_source_leases l ON l.operation_id=o.id AND l.step_key=g.step_key
				WHERE o.id=? AND o.publication IS NULL AND g.phase=? AND l.snapshot_id=?`, parent.ID, phase, group.State.Snapshot.Snapshot.ID).Scan(&retained); err != nil || retained != 1 || runtime.Count("launch") != launches {
				t.Fatal("resume lost parent phase or lease, published the batch, or launched a branch", retained, err)
			}
		})
	}
}

func TestHavenForkConfirmedCaptureFailureCompensatesWithoutBranches(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	faults := &testfixture.SnapshotFaults{}
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, faults.Check, testfixture.RestorableBackend)
	db := service.State.Database()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	runtime.Before = func(name string, _ loomtypes.Resource) error {
		if name == "capture" {
			return errors.New("source capture failure")
		}
		return nil
	}
	faults.Set(func(point string) error {
		if point == "fork_completion_before_commit" {
			return errs.ErrInterrupted
		}
		return nil
	})
	parent, err := service.CommandAdmission.Execute(ctx, principal, "fork", operation.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     2,
	})
	if !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal("fork did not reach compensation", err)
	}
	group, err := sandbox.LoadFork(ctx, db, parent.ID)
	if err != nil || group.State.Phase != "compensating" || group.State.Batch != nil || group.State.Snapshot != nil {
		t.Fatal("expected compensation before allocation", group.State, err)
	}
	child, status, err := machine.LoadChildOperation(ctx, db, parent.ID, "capture")
	if err != nil || status != "failed" {
		t.Fatal("expected failed capture link", status, err)
	}
	capture, err := machine.LoadCapture(ctx, db, child.ID)
	if err != nil || capture.Status != "failed" {
		t.Fatal("expected failed capture step", capture.Status, err)
	}
	t.Run("missing_failed_capture_step", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = tx.Rollback()
		}()
		if _, err = tx.ExecContext(ctx, `DELETE FROM operation_steps WHERE operation_id=? AND step_key='capture'`, child.ID); err != nil {
			t.Fatal(err)
		}
		if _, err = sandbox.LoadForkInTx(ctx, tx, parent.ID); !errors.Is(err, errs.ErrManualRecovery) {
			t.Fatal("failed link alone authorized compensation", err)
		}
	})
	faults.Set(nil)
	if handled, err := service.Forks.Resume(parent.ID); !handled || err != nil {
		t.Fatal("resume with confirmed capture failure", handled, err)
	}
	done, err := service.OperationMonitor.GetForTenant(ctx, principal.TenantID, parent.ID)
	if err != nil || done.Status != "failed" || !slices.Equal(done.Result.SandboxIDs, parent.Result.SandboxIDs) {
		t.Fatal("missing original batch failure", done, err)
	}
	for _, id := range done.Result.SandboxIDs {
		target, err := service.Catalog.Get(ctx, principal, id)
		if err != nil || target.State != "terminated" || target.VMID != "" {
			t.Fatal("forecast target was not retired", target, err)
		}
	}
	var slots, branches int
	if err = db.QueryRowContext(ctx, `SELECT (SELECT SUM(sandbox_slots) FROM quota_resources WHERE tenant_id=?),
		(SELECT COUNT(*) FROM operation_steps WHERE operation_id=? AND step_key LIKE 'link:branch:%')`, principal.TenantID, parent.ID).Scan(&slots, &branches); err != nil || slots != 1 || branches != 0 || runtime.Count("launch") != 1 {
		t.Fatal("capture failure lost the source slot or allocated branches", slots, branches, err)
	}
}

func TestHavenForkCaptureLinkCompletionRefusalRetainsAdmission(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	db := service.State.Database()
	principal := authorization.Principal{
		TenantID: "tenant",
	}
	source := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "source", nil, egress.Policy{
		Mode: "none",
	})
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER reject_capture_link BEFORE UPDATE OF status ON operation_steps
		WHEN OLD.step_key='link:capture' AND NEW.status='succeeded' BEGIN SELECT RAISE(IGNORE); END`); err != nil {
		t.Fatal(err)
	}
	parent, err := service.CommandAdmission.Execute(ctx, principal, "fork", operation.Intent{
		Action:    "fork",
		SandboxID: source.Result.SandboxID,
		Count:     1,
	})
	if err == nil || ctx.Err() != nil || parent.ID == "" || operation.IsTerminal(parent.Status) {
		t.Fatal("refused capture link completion did not stop an unfinished parent", parent, err)
	}
	group, err := sandbox.LoadFork(ctx, db, parent.ID)
	if err != nil || group.State.Phase != "admitted" || group.State.Batch != nil || group.State.Snapshot != nil {
		t.Fatal("capture link refusal advanced the fork", group.State, err)
	}
	child, status, err := machine.LoadChildOperation(ctx, db, parent.ID, "capture")
	if err != nil || status != "pending" {
		t.Fatal("expected original pending capture link", status, err)
	}
	capture, err := machine.LoadCapture(ctx, db, child.ID)
	if err != nil || capture.Status != "succeeded" || runtime.Count("capture") != 1 || runtime.Count("launch") != 1 {
		t.Fatal("expected a successful capture before branch execution", capture.Status, err)
	}
	if _, err = db.ExecContext(ctx, "DROP TRIGGER reject_capture_link"); err != nil {
		t.Fatal(err)
	}
	if handled, err := service.Forks.Resume(parent.ID); !handled || err != nil {
		t.Fatal("resume after link write was restored", handled, err)
	}
	done, err := service.OperationMonitor.GetForTenant(ctx, principal.TenantID, parent.ID)
	if err != nil || done.Status != "succeeded" || !slices.Equal(done.Result.SandboxIDs, parent.Result.SandboxIDs) || runtime.Count("capture") != 1 {
		t.Fatal("resume failed to deliver original targets from the completed capture", done, err)
	}
}

func TestHavenForkCompletionRejectsSQL(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, rejection := range []string{
		"ABORT",
		"IGNORE",
	} {
		t.Run(rejection, func(t *testing.T) {
			service, runtime, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			source := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "source", nil, egress.Policy{
				Mode: "none",
			})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", operation.Intent{
				Action:    "checkpoint",
				SandboxID: source.Result.SandboxID,
			})
			if err != nil {
				t.Fatal(err)
			}
			raise := "RAISE(IGNORE)"
			if rejection == "ABORT" {
				raise = "RAISE(ABORT,'fork completion rejected')"
			}
			if _, err = service.State.Database().ExecContext(ctx, fmt.Sprintf("CREATE TRIGGER reject_fork_completion BEFORE UPDATE OF status ON operation_steps WHEN OLD.step_key='fork_group' AND NEW.status='succeeded' BEGIN SELECT %s; END", raise)); err != nil {
				t.Fatal(err)
			}
			command := operation.Intent{
				Action:       "fork",
				CheckpointID: checkpoint.Result.CheckpointID,
				Count:        2,
				Policy: egress.Policy{
					Mode: "none",
				},
			}
			accepted, err := service.Forks.AdmitFork(ctx, principal, "fork-held", command)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = service.OperationMonitor.Wait(ctx, principal, accepted.ID); err == nil {
				t.Fatal("rejected group completion reported success")
			}
			group, err := sandbox.LoadFork(ctx, service.State.Database(), accepted.ID)
			if err != nil || testutil.Terminal(group.Status) || group.State.Phase != "allocated" || group.State.Batch == nil || len(group.State.Batch.Branches) != 2 {
				t.Fatal("failed completion lost committed branch progress", group, err)
			}
			var leases, publications int
			if err = service.State.Database().QueryRowContext(ctx, "SELECT (SELECT COUNT(*) FROM snapshot_source_leases WHERE operation_id=? AND step_key='fork_group'),(SELECT COUNT(*) FROM operations WHERE id=? AND publication IS NOT NULL)", accepted.ID, accepted.ID).Scan(&leases, &publications); err != nil || leases != 1 || publications != 0 {
				t.Fatal("failed completion retired parent custody or published a result", leases, publications, err)
			}
			before, err := operation.LoadTerminalView(ctx, service.State.Database(), group.State.Batch.Branches[0].Child.ID)
			if err != nil || before.Status != "succeeded" || before.Result.Sandbox == nil {
				t.Fatal("child publication was not retained", before, err)
			}
			launches, captures := runtime.Count("launch"), runtime.Count("capture")
			if _, err = service.State.Database().ExecContext(ctx, "DROP TRIGGER reject_fork_completion"); err != nil {
				t.Fatal(err)
			}
			replayed, err := service.CommandAdmission.Execute(ctx, principal, "fork-held", command)
			if err != nil || replayed.ID != accepted.ID || replayed.Status != "succeeded" {
				t.Fatal("repaired group did not complete original admission", replayed, err)
			}
			if runtime.Count("launch") != launches || runtime.Count("capture") != captures {
				t.Fatal("group replay repeated resource effects")
			}
			after, err := operation.LoadTerminalView(ctx, service.State.Database(), group.State.Batch.Branches[0].Child.ID)
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatal("group replay changed original branch delivery", after, err)
			}
		})
	}
}
