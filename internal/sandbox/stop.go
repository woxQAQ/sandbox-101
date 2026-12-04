package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// Stops retains the original generation and funding proof while confirming
// process exit and network removal before publishing the stopped state.
type Stops struct {
	store            store.Handle
	ctx              context.Context
	vmLifecycleLocks *workflow.KeyedLocks[string]
	lifetime         *workflow.Lifetime
	dispatcher       *workflow.Dispatcher
	proofs           ResourceProofs
	backend          machine.StopBackend
	faultPoint       func(string) error
}

type VMStopsDependencies struct {
	machine.VMExecution

	Lifetime *workflow.Lifetime
	Proofs   ResourceProofs
	Backend  machine.StopBackend
}

func NewVMStops(state *store.State, dependencies VMStopsDependencies, fault func(string) error) *Stops {
	return &Stops{
		store:            state.Handle(),
		ctx:              dependencies.Dispatcher.Context(),
		vmLifecycleLocks: dependencies.LifecycleLocks,
		lifetime:         dependencies.Lifetime,
		dispatcher:       dependencies.Dispatcher,
		proofs:           dependencies.Proofs,
		backend:          dependencies.Backend,
		faultPoint:       fault,
	}
}

func (s *Stops) fault(point string) error {
	if s.faultPoint != nil {
		return s.faultPoint(point)
	}
	return nil
}

func (s *Stops) Resume(id string) (bool, error) {
	if s.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume stop", errs.ErrManualRecovery)
	}
	step, err := LoadStop(s.ctx, s.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	source, err := machine.LoadResourceStep(s.ctx, s.store.Database, step.Input.SourceOperation)
	if err != nil {
		return true, err
	}
	return true, s.vmLifecycleLocks.With(source.Candidate, func() error {
		step, err := LoadStop(s.ctx, s.store.Database, id)
		if err != nil {
			return err
		}
		return s.runStop(step)
	})
}

type StopRequest struct {
	TenantID         string `json:"tenant_id"`
	Key              string `json:"key"`
	SandboxID        string `json:"sandbox_id"`
	ExpectedInstance string `json:"expected_instance"`
}

func (r StopRequest) operationRequest() workflow.Request {
	return workflow.Request{
		Action: "stop",
		Resource: &workflow.ResourceRequest{
			TenantID:         r.TenantID,
			Key:              r.Key,
			SandboxID:        r.SandboxID,
			ExpectedInstance: r.ExpectedInstance,
		},
	}
}

type StopInput struct {
	Lifecycle       string `json:"lifecycle,omitempty"`
	Request         StopRequest
	SourceOperation string
	SourceHash      string
}

type StopStep struct {
	OperationID string
	Hash        string
	Status      string
	Phase       string
	Input       StopInput
}

func LoadStop(ctx context.Context, database store.DBTX, id string) (StopStep, error) {
	step := StopStep{
		OperationID: id,
	}
	record, err := dbgen.New(database).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "stop",
	})
	if err != nil {
		record = dbgen.GetStepRow{}
	}
	input := record.Input
	candidate, expected, action := record.CandidateResourceID, record.ExpectedInstance, record.Action
	step.Hash, step.Status = record.InputHash, record.Status
	if err != nil {
		return step, err
	}
	if workflow.Digest(input) != step.Hash {
		return step, fmt.Errorf("stop input checksum changed")
	}
	if err = json.Unmarshal(input, &step.Input); err != nil {
		return step, err
	}
	step.Phase = record.Phase.String
	if action != "stop" || candidate != step.Input.Request.SandboxID || expected != step.Input.Request.ExpectedInstance {
		return step, fmt.Errorf("stop frozen identity changed")
	}
	return step, nil
}
