package application

import (
	"errors"
	"testing"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestStepRegistryCompleteAndRejectsUnknownStep(t *testing.T) {
	for key, spec := range canonicalStepSpecs {
		if spec.validate == nil {
			t.Fatalf("canonical step %q missing validate proof loader", key)
		}
		if spec.resume == nil {
			t.Fatalf("canonical step %q missing resume handler", key)
		}
		if spec.priority != 0 && spec.priority != 1 {
			t.Fatalf("canonical step %q has invalid priority %d", key, spec.priority)
		}
	}
	if canonicalStepSpecs["direct_retirement"].priority != 0 {
		t.Fatalf("direct_retirement must run before primary steps (priority 0)")
	}
	err := routeUnfinishedSteps(&App{}, "op-unknown", []workflow.StepKind{
		{
			Key:    "unrecognized_step",
			Action: "unknown",
		},
	})
	if !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("unhandled step returned %v, want ErrManualRecovery", err)
	}
	if err := validateWorkflowProof(t.Context(), nil, store.Origin{}, workflow.Step{
		OperationID: "op-unknown",
		Key:         "unrecognized_step",
		Action:      "unknown",
	}); err == nil {
		t.Fatal("validateWorkflowProof accepted an unrecognized step key")
	}
}
