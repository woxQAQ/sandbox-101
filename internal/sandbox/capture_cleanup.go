package sandbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// CaptureCleanup retires raw VMM output only after its original publication and
// stop proofs establish that the retained generation no longer runs.
type CaptureCleanup struct {
	store         store.Handle
	ctx           context.Context
	steps         machine.VMSteps[CaptureCleanupStep]
	admissionGate *workflow.AdmissionGate
	dispatcher    *workflow.Dispatcher
	inspector     machine.InstanceInspector
	faultPoint    func(string) error
}

type captureCleanupDependencies struct {
	machine.VMExecution

	AdmissionGate *workflow.AdmissionGate
	Inspector     machine.InstanceInspector
}

func newCaptureCleanup(state *store.State, dependencies captureCleanupDependencies, fault func(string) error) *CaptureCleanup {
	return &CaptureCleanup{
		store: state.Handle(),
		ctx:   dependencies.Dispatcher.Context(),
		steps: machine.VMSteps[CaptureCleanupStep]{
			VMLifecycleLocks: dependencies.LifecycleLocks,
			Load: func(ctx context.Context, id string) (CaptureCleanupStep, error) {
				return LoadCaptureCleanup(ctx, state.Database(), id)
			},
		},
		admissionGate: dependencies.AdmissionGate,
		dispatcher:    dependencies.Dispatcher,
		inspector:     dependencies.Inspector,
		faultPoint:    fault,
	}
}

func (cc *CaptureCleanup) fault(point string) error {
	if cc.faultPoint != nil {
		return cc.faultPoint(point)
	}
	return nil
}

func (cc *CaptureCleanup) inspectStoppedGenerations(generations []machine.ResourceStep) error {
	return machine.InspectStoppedGenerations(cc.ctx, cc.inspector, generations)
}

func (cc *CaptureCleanup) Resume(id string) (bool, error) {
	if cc.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume raw cleanup", errs.ErrManualRecovery)
	}
	return cc.steps.Resume(cc.ctx, id, cc.runCaptureCleanup)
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
	CaptureCleanupInput struct {
		Request CaptureCleanupRequest
		Capture machine.CaptureStep
		Stop    StopStep
	}
	CaptureCleanupStep struct {
		OperationID string
		Hash        string
		Status      string
		Phase       string
		Input       CaptureCleanupInput
	}
)

func (r CaptureCleanupRequest) operationRequest() workflow.Request {
	return workflow.Request{
		Action: "capture_cleanup",
		Resource: &workflow.ResourceRequest{
			TenantID:          r.TenantID,
			Key:               r.Key,
			SourceOperationID: r.CaptureOperationID,
			StopOperationID:   r.StopOperationID,
		},
	}
}

func (step CaptureCleanupStep) SourceVMID() string {
	return step.Input.Capture.SourceVMID()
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
	if workflow.Digest(input) != step.Hash {
		return step, fmt.Errorf("raw capture cleanup checksum changed")
	}
	if err = json.Unmarshal(input, &step.Input); err != nil {
		return step, err
	}
	step.Phase = record.Phase.String
	if action != "capture_cleanup" || candidate != step.SourceVMID() || expected != step.Input.Capture.Input.Request.ExpectedInstance {
		return step, fmt.Errorf("raw capture cleanup identity changed")
	}
	return step, nil
}
