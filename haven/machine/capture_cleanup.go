package machine

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

// CaptureCleanup retires raw VMM output only after its original publication and
// stop proofs establish that the retained generation no longer runs.
type CaptureCleanup struct {
	store         store.Handle
	ctx           context.Context
	storeWriteMu  *sync.Mutex
	steps         vmSteps[CaptureCleanupStep]
	admissionGate execution.AdmissionGate
	workers       *execution.Workers
	inspector     InstanceInspector
	collaborator  SandboxCollaborator
	faultPoint    func(string) error
}

type CaptureCleanupDependencies struct {
	VMExecution
	AdmissionGate execution.AdmissionGate
	Inspector     InstanceInspector
	Collaborator  SandboxCollaborator
}

func NewCaptureCleanup(state *store.State, dependencies CaptureCleanupDependencies, fault func(string) error) *CaptureCleanup {
	return &CaptureCleanup{
		store:        state.Handle(),
		ctx:          dependencies.Workers.Context(),
		storeWriteMu: dependencies.VMGuards.StoreWriteMu,
		steps: vmSteps[CaptureCleanupStep]{
			vmLifecycleLocks: dependencies.VMGuards.LifecycleLocks,
			load: func(ctx context.Context, id string) (CaptureCleanupStep, error) {
				return LoadCaptureCleanup(ctx, state.Database(), id)
			},
		},
		admissionGate: dependencies.AdmissionGate,
		workers:       dependencies.Workers,
		inspector:     dependencies.Inspector,
		collaborator:  dependencies.Collaborator,
		faultPoint:    fault,
	}
}

func (cc *CaptureCleanup) fault(point string) error {
	if cc.faultPoint != nil {
		return cc.faultPoint(point)
	}
	return nil
}

func (cc *CaptureCleanup) inspectStoppedGenerations(generations []ResourceStep) error {
	return inspectStoppedGenerations(cc.ctx, cc.inspector, generations)
}

func (cc *CaptureCleanup) dispatch(id string) {
	if cc.store.ManualRecovery {
		return
	}
	cc.workers.Start(id, func() error {
		handled, err := cc.Resume(id)
		if err != nil {
			return err
		}
		if !handled {
			return fmt.Errorf("raw cleanup lacks matching immutable step")
		}
		return nil
	})
}

func (cc *CaptureCleanup) Resume(id string) (bool, error) {
	if cc.collaborator.ReadSandbox == nil {
		return false, fmt.Errorf("%w: required CaptureCleanup capability port unavailable", errs.ErrManualRecovery)
	}

	if cc.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume raw cleanup", errs.ErrManualRecovery)
	}
	return cc.steps.resume(cc.ctx, id, cc.runCaptureCleanup)
}

func ValidateCaptureCleanup(ctx context.Context, database store.DBTX, id string) error {
	_, err := LoadCaptureCleanup(ctx, database, id)
	return err
}

type (
	CaptureCleanupRequest struct {
		TenantID           string `json:"tenant_id"`
		Key                string `json:"key"`
		CaptureOperationID string `json:"capture_operation_id"`
		StopOperationID    string `json:"stop_operation_id"`
	}
	captureCleanupInput struct {
		Request CaptureCleanupRequest
		Capture CaptureStep
		Stop    StopStep
	}
	CaptureCleanupStep struct {
		OperationID string
		Hash        string
		Status      string
		Phase       string
		Input       captureCleanupInput
	}
)

func (step CaptureCleanupStep) sourceVMID() string {
	return step.Input.Capture.sourceVMID()
}

func LoadCaptureCleanup(ctx context.Context, q store.DBTX, id string) (CaptureCleanupStep, error) {
	step := CaptureCleanupStep{
		OperationID: id,
	}
	record, err := dbgen.New(q).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "capture_cleanup",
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
		return step, fmt.Errorf("raw capture cleanup checksum changed")
	}
	if err = json.Unmarshal(input, &step.Input); err != nil {
		return step, err
	}
	step.Phase = record.Phase.String
	if action != "capture_cleanup" || candidate != step.sourceVMID() || expected != step.Input.Capture.Input.Request.ExpectedInstance {
		return step, fmt.Errorf("raw capture cleanup identity changed")
	}
	return step, nil
}
