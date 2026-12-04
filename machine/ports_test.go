package machine_test

import (
	"context"
	"sync"
	"testing"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/machine"
)

func TestMissingCapabilityPortsFailFastAtConstruction(t *testing.T) {
	ctx := context.Background()
	state := testfixture.OpenState(t)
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
				StoreWriteMu: guards.StoreWriteMu,
				Lifetime:     lifetime,
				Workers:      workers,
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
