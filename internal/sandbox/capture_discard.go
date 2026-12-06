package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

// CaptureDiscard reclaims a failed capture while retaining the original VM and
// disk. Frozen stop, generation and funding proofs authorize each handoff.
type CaptureDiscard struct {
	store      store.Handle
	ctx        context.Context
	steps      machine.VMSteps[CaptureDiscardStep]
	lifetime   *workflow.Lifetime
	dispatcher *workflow.Dispatcher
	proofs     ResourceProofs
	inspector  machine.InstanceInspector
	faultPoint func(string) error
}

type captureDiscardDependencies struct {
	machine.VMExecution

	Lifetime  *workflow.Lifetime
	Proofs    ResourceProofs
	Inspector machine.InstanceInspector
}

func newCaptureDiscard(state *store.State, dependencies captureDiscardDependencies, fault func(string) error) *CaptureDiscard {
	return &CaptureDiscard{
		store: state.Handle(),
		ctx:   dependencies.Dispatcher.Context(),
		steps: machine.VMSteps[CaptureDiscardStep]{
			VMLifecycleLocks: dependencies.LifecycleLocks,
			Load: func(ctx context.Context, id string) (CaptureDiscardStep, error) {
				return LoadCaptureDiscard(ctx, state.Database(), id)
			},
		},
		lifetime:   dependencies.Lifetime,
		dispatcher: dependencies.Dispatcher,
		proofs:     dependencies.Proofs,
		inspector:  dependencies.Inspector,
		faultPoint: fault,
	}
}

func (cd *CaptureDiscard) fault(point string) error {
	if cd.faultPoint != nil {
		return cd.faultPoint(point)
	}
	return nil
}

func (cd *CaptureDiscard) inspectStoppedGenerations(generations []machine.ResourceStep) error {
	return machine.InspectStoppedGenerations(cd.ctx, cd.inspector, generations)
}

func (cd *CaptureDiscard) Resume(id string) (bool, error) {
	if cd.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume capture discard", errs.ErrManualRecovery)
	}
	return cd.steps.Resume(cd.ctx, id, cd.runCaptureDiscard)
}

func ValidateCaptureDiscard(ctx context.Context, database store.DBTX, id string) error {
	_, err := LoadCaptureDiscard(ctx, database, id)
	return err
}

type CaptureDiscardRequest struct {
	TenantID          string `json:"tenant_id"`
	Key               string `json:"key"`
	SandboxID         string `json:"sandbox_id"`
	FailedOperationID string `json:"failed_operation_id"`
	ExpectedInstance  string `json:"expected_instance"`
	StopOperationID   string `json:"stop_operation_id"`
}

func (r CaptureDiscardRequest) operationRequest() workflow.Request {
	return workflow.Request{
		Action: "capture_discard",
		Resource: &workflow.ResourceRequest{
			TenantID:          r.TenantID,
			Key:               r.Key,
			SandboxID:         r.SandboxID,
			SourceOperationID: r.FailedOperationID,
			ExpectedInstance:  r.ExpectedInstance,
			StopOperationID:   r.StopOperationID,
		},
	}
}

type (
	CaptureDiscardInput struct {
		Lifecycle string `json:"lifecycle,omitempty"`
		Request   CaptureDiscardRequest
		Source    machine.CaptureStep
		StopHash  string
	}
	CaptureDiscardStep struct {
		OperationID string
		Hash        string
		Status      string
		Phase       string
		Input       CaptureDiscardInput
	}
)

func (step CaptureDiscardStep) SourceVMID() string {
	return step.Input.Source.SourceVMID()
}

func LoadCaptureDiscard(ctx context.Context, q store.DBTX, id string) (CaptureDiscardStep, error) {
	step := CaptureDiscardStep{
		OperationID: id,
	}
	record, err := dbgen.New(q).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "capture_discard",
	})
	if err != nil {
		record = dbgen.GetStepRow{}
	}
	input := record.Input
	action, candidate, expected := record.Action, record.CandidateResourceID, record.ExpectedInstance
	step.Hash, step.Status = record.InputHash, record.Status
	if err != nil {
		return step, err
	}
	if workflow.Digest(input) != step.Hash {
		return step, fmt.Errorf("capture discard input checksum changed")
	}
	if err = json.Unmarshal(input, &step.Input); err != nil {
		return step, err
	}
	step.Phase = record.Phase.String
	if action != "capture_discard" || candidate != step.Input.Source.Input.Snapshot.ID || expected != step.Input.Request.ExpectedInstance {
		return step, fmt.Errorf("capture discard frozen identity changed")
	}
	return step, nil
}

// captureDiscardAdmissionProof requires the original failed capture to retain
// custody. The discard operation and its transferred holders do not exist yet.
func (cd *CaptureDiscard) captureDiscardAdmissionProof(ctx context.Context, tx *sql.Tx, step CaptureDiscardStep) error {
	if _, err := cd.verifyCaptureDiscardSource(ctx, tx, step, ""); err != nil {
		return err
	}
	return verifyCaptureDiscardCustody(ctx, tx, step, captureDiscardCustody{
		Deleting:      false,
		CleanupStatus: "blocked",
		Holder: machine.CostHolder{
			Kind: "engine_dependency",
			ID:   step.Input.Source.OperationID + ":capture",
		},
	})
}

// captureDiscardProof requires admitted ownership and the exact transferred
// cleanup responsibility before effects or completion can proceed.
func (cd *CaptureDiscard) captureDiscardProof(ctx context.Context, tx *sql.Tx, step CaptureDiscardStep) error {
	record, err := cd.verifyCaptureDiscardSource(ctx, tx, step, step.OperationID)
	if err != nil {
		return err
	}
	if step.Input.Lifecycle != "" {
		childOp, _, err := machine.LoadChildOperationInTx(ctx, tx, step.Input.Lifecycle, "failed-capture:"+step.Input.Source.OperationID)
		if err != nil {
			return err
		}
		if childOp.ID != step.OperationID {
			return fmt.Errorf("capture discard release child changed")
		}
	}
	if err = verifyCaptureDiscardCustody(ctx, tx, step, captureDiscardCustody{
		Deleting:      true,
		CleanupStatus: "transferred",
		Holder: machine.CostHolder{
			Kind: "cleanup",
			ID:   step.OperationID + ":capture_discard",
		},
	}); err != nil {
		return err
	}
	input, request := step.Input, step.Input.Request
	snapshot := input.Source.Input.Snapshot
	resource := input.Source.Input.Source
	count, err := machine.MatchingCleanupCount(ctx, tx, machine.CleanupQuery{
		ID:           "capture_discard:" + step.OperationID,
		OperationID:  step.OperationID,
		ResourceKind: "snapshot",
		ResourceID:   snapshot.ID,
		Status:       "pending",
		WitnessHash:  workflow.Digest(workflow.Encode(input)),
	})
	if err != nil || count != 1 {
		return fmt.Errorf("capture discard responsibility changed: %v", err)
	}
	// Decode the discard result independently; missing fields cannot inherit
	// identity from the original failed capture result.
	projection, err := workflow.NewRepositoryInTx(tx).LoadProjectionSource(ctx, step.OperationID)
	if err != nil {
		return err
	}
	result := projection.Result
	if !projection.Request.Equal(request.operationRequest()) || workflow.IsTerminal(projection.Status) || projection.ScopeKind != "tenant" || projection.ScopeID != request.TenantID || result.SnapshotID != snapshot.ID || result.VMID != resource.Candidate || result.SandboxID != record.ID {
		return fmt.Errorf("capture discard parent identity changed")
	}
	return nil
}

// captureDiscardCustody is the exact responsibility expected at one durable
// boundary. These facts are matched directly against storage, without selecting
// execution paths or inferring a holder from current catalog state.
type captureDiscardCustody struct {
	Deleting      bool
	CleanupStatus string
	Holder        machine.CostHolder
}

func verifyCaptureDiscardCustody(ctx context.Context, tx *sql.Tx, step CaptureDiscardStep, expected captureDiscardCustody) error {
	input, request := step.Input, step.Input.Request
	source := input.Source
	resource := source.Input.Source
	snapshot := source.Input.Snapshot
	record, deleting, published, err := machine.GetCaptureSnapshot(ctx, tx, snapshot.ID, resource.Candidate)
	if err != nil {
		return err
	}
	if published || deleting != expected.Deleting || !reflect.DeepEqual(record, snapshot) {
		return fmt.Errorf("capture discard unpublished catalog changed")
	}
	body, err := machine.CleanupBody(ctx, tx, machine.CleanupQuery{
		ID:           "capture:" + source.OperationID,
		OperationID:  source.OperationID,
		ResourceKind: "snapshot",
		ResourceID:   snapshot.ID,
		Status:       expected.CleanupStatus,
	})
	if err != nil {
		return err
	}
	if body != source.Hash {
		return fmt.Errorf("capture discard original cleanup changed")
	}
	shape := resource.Input.Resource.Config.Shape
	if count, err := machine.CountSnapshotHostCharge(ctx, tx, snapshot.ID, (2*shape.MemoryMiB+shape.DiskMiB+224)<<20); err != nil || count != 1 {
		return fmt.Errorf("capture discard responsibility changed: %v", err)
	}
	checks := []struct {
		count func() (int64, error)
		want  int64
	}{
		{func() (int64, error) {
			return tenant.CountMatchingCost(ctx, tx, tenant.Cost{
				CostIdentity: tenant.CostIdentity{
					TenantID:        request.TenantID,
					Kind:            "pending_storage",
					Key:             source.OperationID + ":capture",
					SourceOperation: source.OperationID,
				},
				StorageMiB: shape.DiskMiB + shape.MemoryMiB,
			})
		}, 1},
		{func() (int64, error) {
			return countCostHolders(ctx, tx, tenant.CostIdentity{
				TenantID:        request.TenantID,
				Kind:            "pending_storage",
				Key:             source.OperationID + ":capture",
				SourceOperation: source.OperationID,
			})
		}, 1},
		{func() (int64, error) {
			return CountCostHolder(ctx, tx, tenant.CostIdentity{
				TenantID:        request.TenantID,
				Kind:            "pending_storage",
				Key:             source.OperationID + ":capture",
				SourceOperation: source.OperationID,
			}, expected.Holder)
		}, 1},
		{func() (int64, error) {
			return machine.CountVMSourceCaptureStep(ctx, tx, resource.Candidate, source.OperationID)
		}, 1},
		{func() (int64, error) {
			return machine.CountStepImageHolder(ctx, tx, source.OperationID, resource.Input.Resource.Config.Image)
		}, 1},
		{func() (int64, error) {
			return machine.CountSnapshotLiveHolders(ctx, tx, snapshot.ID)
		}, 0},
	}
	for _, check := range checks {
		if count, err := check.count(); err != nil || count != check.want {
			return fmt.Errorf("capture discard responsibility changed: %v", err)
		}
	}
	owners, err := machine.CountCaptureOwnerInTx(ctx, tx, snapshot.ID, request.TenantID, source.OperationID)
	if err != nil || owners != 1 {
		return fmt.Errorf("capture discard responsibility changed: %v", err)
	}
	publications, err := machine.CountSnapshotPublication(ctx, tx, snapshot.ID)
	if err != nil || publications != 0 {
		return fmt.Errorf("capture discard responsibility changed: %v", err)
	}
	leases, err := machine.CountSnapshotSourceLeases(ctx, tx, snapshot.ID)
	if err != nil || leases != 0 {
		return fmt.Errorf("capture discard responsibility changed: %v", err)
	}
	return nil
}
