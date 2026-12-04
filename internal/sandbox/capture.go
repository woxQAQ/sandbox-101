package sandbox

import (
	"context"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

type CaptureBackend interface {
	machine.InstanceInspector

	loomtypes.SnapshotCompatibility
	// Pause suspends guest execution before capture.
	Pause(ctx context.Context, resource loomtypes.Resource) error
	// Unpause continues guest execution after a pause.
	Unpause(ctx context.Context, resource loomtypes.Resource) error
	// Capture writes the paused VM state to the supplied directory.
	Capture(ctx context.Context, resource loomtypes.Resource, directory string) error
}

// Captures freezes source custody and peak responsibility before pausing, then
// resumes the source before completing durable snapshot publication.
type Captures struct {
	store       store.Handle
	ctx         context.Context
	steps       machine.VMSteps[machine.CaptureStep]
	captureSlot chan struct{}
	lifetime    *workflow.Lifetime
	dispatcher  *workflow.Dispatcher
	backend     CaptureBackend
	safetyBytes int64
	faultPoint  func(string) error
}

type CapturesDependencies struct {
	machine.VMExecution

	Lifetime *workflow.Lifetime
	Backend  CaptureBackend
}

type CapturesOptions struct {
	SafetyBytes int64
	Fault       func(string) error
}

func NewCaptures(state *store.State, dependencies CapturesDependencies, options CapturesOptions) *Captures {
	return &Captures{
		store: state.Handle(),
		ctx:   dependencies.Dispatcher.Context(),
		steps: machine.VMSteps[machine.CaptureStep]{
			VMLifecycleLocks: dependencies.LifecycleLocks,
			Load: func(ctx context.Context, id string) (machine.CaptureStep, error) {
				return machine.LoadCapture(ctx, state.Database(), id)
			},
		},
		captureSlot: make(chan struct{}, 1),
		lifetime:    dependencies.Lifetime,
		dispatcher:  dependencies.Dispatcher,
		backend:     dependencies.Backend,
		safetyBytes: options.SafetyBytes,
		faultPoint:  options.Fault,
	}
}

func (c *Captures) fault(point string) error {
	if c.faultPoint != nil {
		return c.faultPoint(point)
	}
	return nil
}

func (c *Captures) validateStep(step machine.ResourceStep) error {
	return machine.ValidateResourceStep(c.store.Directory, step)
}

func (c *Captures) Resume(id string) (bool, error) {
	if c.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume capture", errs.ErrManualRecovery)
	}
	return c.steps.Resume(c.ctx, id, c.runCapture)
}
