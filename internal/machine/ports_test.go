package machine_test

import (
	"testing"

	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestSnapshotDeletionRequiresExternalUsers(t *testing.T) {
	state := testfixture.OpenState(t)
	lifetime := workflow.NewLifetime(t.Context())
	workers := workflow.NewWorkers(lifetime)
	dispatcher := workflow.NewDispatcher(workers, false, nil)
	defer func() {
		if err := lifetime.Close(t.Context(), func() {}, state.Close); err != nil {
			t.Error(err)
		}
	}()
	defer func() {
		if recover() == nil {
			t.Fatal("NewSnapshotDeletion did not panic without ExternalUsers")
		}
	}()
	machine.NewSnapshotDeletion(state, machine.SnapshotDeletionDependencies{
		Lifetime:   lifetime,
		Dispatcher: dispatcher,
	}, machine.SnapshotDeletionOptions{})
}
