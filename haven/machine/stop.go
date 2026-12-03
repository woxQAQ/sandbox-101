package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

type StopBackend interface {
	InstanceInspector

	// Stop stops the process identified by the resource receipt.
	Stop(ctx context.Context, resource loomtypes.Resource) error
	// SetNetworkEnabled sets the host network link state for the identified instance.
	SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error
}

// Stops retains the original generation and funding proof while confirming
// process exit and network removal before publishing the stopped state.
type Stops struct {
	store            store.Handle
	ctx              context.Context
	storeWriteMu     *sync.Mutex
	vmLifecycleLocks *execution.KeyedLocks[string]
	lifetime         *execution.Lifetime
	workers          *execution.Workers
	proofs           ResourceProofs
	backend          StopBackend
	collaborator     SandboxCollaborator
	faultPoint       func(string) error
}

type VMStopsDependencies struct {
	VMExecution
	Lifetime     *execution.Lifetime
	Proofs       ResourceProofs
	Backend      StopBackend
	Collaborator SandboxCollaborator
}

func NewVMStops(state *store.State, dependencies VMStopsDependencies, fault func(string) error) *Stops {
	return &Stops{
		store:            state.Handle(),
		ctx:              dependencies.Workers.Context(),
		storeWriteMu:     dependencies.VMGuards.StoreWriteMu,
		vmLifecycleLocks: dependencies.VMGuards.LifecycleLocks,
		lifetime:         dependencies.Lifetime,
		workers:          dependencies.Workers,
		proofs:           dependencies.Proofs,
		backend:          dependencies.Backend,
		collaborator:     dependencies.Collaborator,
		faultPoint:       fault,
	}
}

func (s *Stops) fault(point string) error {
	if s.faultPoint != nil {
		return s.faultPoint(point)
	}
	return nil
}

func (s *Stops) dispatch(id string) {
	if s.store.ManualRecovery {
		return
	}
	s.workers.Start(id, func() error {
		handled, err := s.Resume(id)
		if err != nil {
			return err
		}
		if !handled {
			return fmt.Errorf("stop lacks matching immutable step")
		}
		return nil
	})
}

func (s *Stops) Resume(id string) (bool, error) {
	if s.collaborator.ReadSandbox == nil {
		return false,

			fmt.Errorf("%w: required Stops capability port unavailable",
				errs.ErrManualRecovery,
			)
	}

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
	source, err := LoadResourceStep(s.ctx, s.store.Database, step.Input.SourceOperation)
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
	if operation.Digest(input) != step.Hash {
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
