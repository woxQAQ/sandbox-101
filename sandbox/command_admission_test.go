package sandbox

import (
	"slices"
	"testing"

	"github.com/woxQAQ/haven/operation"
)

func TestCommandAdmissionDispatchesEverySubmittableAction(t *testing.T) {
	// The dispatch table is built from method values, so a zero value is enough
	// to read its keys without admitting anything.
	handlers := (&CommandAdmission{}).handlers()
	dispatched := make([]string, 0, len(handlers))
	for action := range handlers {
		dispatched = append(dispatched, action)
	}
	slices.Sort(dispatched)
	declared := operation.SubmittableActions()
	if !slices.Equal(dispatched, declared) {
		t.Fatalf("admission dispatches %v, but operation declares submittable actions %v", dispatched, declared)
	}
}
