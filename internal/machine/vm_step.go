package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
)

// VMStep identifies a workflow step bound to a specific logical VM.
type VMStep interface {
	// SourceVMID identifies the logical VM in the frozen source proof.
	SourceVMID() string
}

// VMSteps associates a recovery route's frozen step loader with the shared VM lock domain.
type VMSteps[S VMStep] struct {
	VMLifecycleLocks *workflow.KeyedLocks[string]
	Load             func(context.Context, string) (S, error)
}

// Resume loads the step to route recovery, acquires the VM lifecycle lock,
// reloads the step under the lock, and runs the callback only when the frozen
// VM identity matches.
func (steps VMSteps[S]) Resume(ctx context.Context, id string, run func(S) error) (bool, error) {
	original, err := steps.Load(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	vmID := original.SourceVMID()
	return true, steps.VMLifecycleLocks.With(vmID, func() error {
		current, err := steps.Load(ctx, id)
		if err != nil {
			return err
		}
		if current.SourceVMID() != vmID {
			return fmt.Errorf("%w: source VM changed for operation %s", errs.ErrManualRecovery, id)
		}
		return run(current)
	})
}
