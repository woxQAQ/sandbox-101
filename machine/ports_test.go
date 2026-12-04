package machine_test

import (
	"context"
	"testing"

	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/machine"
)

func TestMissingCapabilityPortsFailFastAtConstruction(t *testing.T) {
	ctx := context.Background()
	state := testfixture.OpenState(t)
	lifetime := workflow.NewLifetime(ctx)
	workers := workflow.NewWorkers(lifetime)
	dispatcher := workflow.NewDispatcher(workers, false, nil)
	guards := machine.VMGuards{
		LifecycleLocks: new(workflow.KeyedLocks[string]),
	}
	vmExecution := machine.VMExecution{
		VMGuards:   guards,
		Dispatcher: dispatcher,
	}
	defer func() {
		if err := lifetime.Close(ctx, func() {}, func() error {
			return nil
		}); err != nil {
			t.Error(err)
		}
	}()

	for _, scenario := range []struct {
		name string
		wire func()
	}{
		{"captures", func() {
			machine.NewCaptures(state, machine.CapturesDependencies{
				VMExecution: vmExecution,
				Lifetime:    lifetime,
			}, machine.CapturesOptions{})
		}},
		{"capture_cleanup", func() {
			machine.NewCaptureCleanup(state, machine.CaptureCleanupDependencies{
				VMExecution: vmExecution,
			}, nil)
		}},
		{"capture_discard", func() {
			machine.NewCaptureDiscard(state, machine.CaptureDiscardDependencies{
				VMExecution: vmExecution,
				Lifetime:    lifetime,
			}, nil)
		}},
		{"stops", func() {
			machine.NewVMStops(state, machine.VMStopsDependencies{
				VMExecution: vmExecution,
				Lifetime:    lifetime,
			}, nil)
		}},
		{"vm_reclamation", func() {
			machine.NewVMReclamation(state, machine.VMReclamationDependencies{
				VMExecution: vmExecution,
				Lifetime:    lifetime,
			}, nil)
		}},
		{"snapshot_deletion", func() {
			machine.NewSnapshotDeletion(state, machine.SnapshotDeletionDependencies{
				Lifetime:   lifetime,
				Dispatcher: dispatcher,
			}, nil)
		}},
		{"provisioning", func() {
			machine.NewProvisioning(state, machine.ProvisioningDependencies{
				Context:  ctx,
				VMGuards: guards,
			}, nil)
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("%s accepted missing required ports without failing fast", scenario.name)
				}
			}()
			scenario.wire()
		})
	}
}
