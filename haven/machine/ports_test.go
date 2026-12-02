package machine_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
)

func TestMissingCapabilityPortsRetainIntentAndResponsibility(t *testing.T) {
	ctx := context.Background()
	state := testfixture.OpenState(t)
	var err error
	lifetime := execution.NewLifetime(ctx)
	workers := execution.NewWorkers(lifetime)
	guards := machine.VMGuards{
		StoreWriteMu:   new(sync.Mutex),
		LifecycleLocks: new(execution.KeyedLocks[string]),
	}
	vmExecution := machine.VMExecution{
		VMGuards: guards,
		Workers:  workers,
	}
	defer func() {
		if err := lifetime.Close(ctx, func() {}, func() error {
			return nil
		}); err != nil {
			t.Error(err)
		}
	}()
	if err = operation.New(state.Database()).RecordAdmission(ctx, operation.Admission{
		ID:        "retained",
		ScopeKind: "node",
		Key:       "retained",
		Request: operation.Request{
			Action:   "snapshot",
			Resource: &operation.ResourceRequest{},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// A live publication row owns its capture peak; the missing ports below must
	// leave that exact charge untouched.
	if _, err = state.Database().ExecContext(ctx, "INSERT INTO snapshots(id,source_vm_id,tenant_id,capture_operation_id,source_instance,directory,published,deleting,host_bytes) VALUES('retained','vm-retained','tenant','retained','run-retained','/retained',0,0,4096)"); err != nil {
		t.Fatal(err)
	}
	var changesBefore int64
	if err = state.Database().QueryRowContext(ctx, "SELECT total_changes()").Scan(&changesBefore); err != nil {
		t.Fatal(err)
	}

	captures := machine.NewCaptures(state, machine.CapturesDependencies{
		VMExecution: vmExecution,
		Lifetime:    lifetime,
	}, machine.CapturesOptions{})
	stops := machine.NewVMStops(state, machine.VMStopsDependencies{
		VMExecution: vmExecution,
		Lifetime:    lifetime,
	}, nil)
	vmReclamation := machine.NewVMReclamation(state, machine.VMReclamationDependencies{
		VMExecution: vmExecution,
		Lifetime:    lifetime,
	}, nil)
	snapshots := machine.NewSnapshotDeletion(state, machine.SnapshotDeletionDependencies{
		StoreWriteMu: guards.StoreWriteMu,
		Lifetime:     lifetime,
		Workers:      workers,
	}, nil)
	provision := machine.NewProvisioning(state, machine.ProvisioningDependencies{
		Context:  ctx,
		VMGuards: guards,
	}, nil)
	for _, scenario := range []struct {
		name string
		run  func() error
	}{
		{"capture admission", func() error {
			_, err := captures.AdmitCapture(ctx, machine.CaptureRequest{})
			return err
		}},
		{"capture recovery", func() error {
			_, err := captures.Resume("retained")
			return err
		}},
		{"stop admission", func() error {
			_, err := stops.AdmitStop(ctx, machine.StopRequest{})
			return err
		}},
		{"stop recovery", func() error {
			_, err := stops.Resume("retained")
			return err
		}},
		{"release admission", func() error {
			_, err := vmReclamation.AdmitRelease(ctx, machine.ReleaseRequest{})
			return err
		}},
		{"release recovery", func() error {
			_, err := vmReclamation.ResumeRelease("retained")
			return err
		}},
		{"snapshot admission", func() error {
			_, err := snapshots.AdmitSnapshotDelete(ctx, machine.SnapshotDeleteRequest{})
			return err
		}},
		{"snapshot recovery", func() error {
			_, err := snapshots.Resume("retained")
			return err
		}},
		{"provisioning", func() error {
			return provision.Resume("retained")
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			if err := scenario.run(); !errors.Is(err, errs.ErrManualRecovery) {
				t.Fatalf("missing port did not fail closed: %v", err)
			}
			var current int64
			if err := state.Database().QueryRowContext(ctx, "SELECT total_changes()").Scan(&current); err != nil || current != changesBefore {
				t.Fatalf("missing port mutated durable state: %d/%d %v", current, changesBefore, err)
			}
			worker := workers.State("retained")
			if worker.Active || worker.Completed {
				t.Fatalf("missing port dispatched work: %+v", worker)
			}
		})
	}
	var status string
	if err = state.Database().QueryRowContext(ctx, "SELECT status FROM operations WHERE id='retained'").Scan(&status); err != nil || status != "pending" {
		t.Fatal(status, err)
	}
	capacity, err := quota.HostUsage(ctx, state.Database())
	if err != nil || capacity.Bytes != 4096 {
		t.Fatal("missing port retired responsibility", capacity, err)
	}
}
