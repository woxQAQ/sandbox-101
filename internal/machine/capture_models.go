package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

const CaptureAction = "snapshot"

type CaptureRequest struct {
	TenantID         string `json:"tenant_id"`
	Key              string `json:"key"`
	SandboxID        string `json:"sandbox_id"`
	ExpectedInstance string `json:"expected_instance"`
}

func (request CaptureRequest) OperationRequest() workflow.Request {
	return workflow.Request{
		Action: "snapshot",
		Resource: &workflow.ResourceRequest{
			TenantID:         request.TenantID,
			Key:              request.Key,
			SandboxID:        request.SandboxID,
			ExpectedInstance: request.ExpectedInstance,
		},
	}
}

// CaptureInput freezes the physical capture parameters together with an opaque
// owner snapshot (encoded by the caller, e.g. sandbox.SandboxRecord) so machine
// never depends on sandbox types.
type CaptureInput struct {
	Request      CaptureRequest  `json:"request"`
	Source       ResourceStep    `json:"source"`
	Owner        json.RawMessage `json:"owner"`
	Snapshot     SnapshotRecord  `json:"snapshot"`
	Backend      string          `json:"backend"`
	Architecture string          `json:"architecture"`
	CPU          string          `json:"cpu"`
}

type CaptureState struct {
	Phase           string                   `json:"phase"`
	Boundary        *storage.CaptureBoundary `json:"boundary,omitempty"` // Recorded identities of the capture parent and publication directory.
	ResumeRequired  bool                     `json:"resume_required"`
	Captured        bool                     `json:"captured"`
	Materialized    bool                     `json:"materialized"`
	Files           map[string]string        `json:"files,omitempty"`
	ArtifactsSynced bool                     `json:"artifacts_synced"`
	Error           string                   `json:"error,omitempty"`
}

type CaptureStep struct {
	OperationID string
	Hash        string
	Status      string
	Input       CaptureInput
	State       CaptureState
}

func (step CaptureStep) SourceVMID() string {
	return step.Input.Source.Candidate
}

func LoadCapture(ctx context.Context, query store.TransactionalDB, operationID string) (CaptureStep, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (CaptureStep, error) {
		return LoadCaptureInTx(ctx, tx, operationID)
	})
}

func LoadCaptureInTx(ctx context.Context, query *sql.Tx, operationID string) (CaptureStep, error) {
	step := CaptureStep{
		OperationID: operationID,
	}
	record, err := dbgen.New(query).GetStep(ctx, dbgen.GetStepParams{
		OperationID: operationID,
		StepKey:     "capture",
	})
	if err != nil {
		return step, err
	}
	input := record.Input
	action, candidate, instance := record.Action, record.CandidateResourceID, record.ExpectedInstance
	step.Hash, step.Status = record.InputHash, record.Status
	if workflow.Digest(input) != step.Hash {
		return step, fmt.Errorf("%w: capture input checksum changed", errs.ErrManualRecovery)
	}
	if err = json.Unmarshal(input, &step.Input); err != nil {
		return step, fmt.Errorf("%w: invalid capture input: %v", errs.ErrManualRecovery, err)
	}
	state, present, err := store.UnmarshalDoc[CaptureState](record.Progress)
	if err != nil || !present {
		return step, fmt.Errorf("%w: cannot read capture progress for %s: %v", errs.ErrManualRecovery, operationID, err)
	}
	if state.Phase != record.Phase.String {
		return step, fmt.Errorf("%w: capture phase disagrees with its progress", errs.ErrManualRecovery)
	}
	step.State = state
	if action != CaptureAction || candidate != step.Input.Snapshot.ID || instance != step.Input.Request.ExpectedInstance || !storage.ValidResourceID(candidate, "snap-") {
		return step, fmt.Errorf("%w: capture identity changed", errs.ErrManualRecovery)
	}
	if record.SourceVmID != step.Input.Source.Candidate || record.ImageDigest != step.Input.Source.Input.Resource.Config.Image {
		return step, fmt.Errorf("%w: capture source VM or image identity disagrees with its frozen input", errs.ErrManualRecovery)
	}
	return step, nil
}

func TransitionCapture(ctx context.Context, tx *sql.Tx, step CaptureStep, next CaptureState, status string) error {
	return store.RequireOne(dbgen.New(tx).TransitionCapture(ctx, dbgen.TransitionCaptureParams{
		OperationID:    step.OperationID,
		InputHash:      step.Hash,
		PreviousStatus: step.Status,
		PreviousPhase: sql.NullString{
			String: step.State.Phase,
			Valid:  true,
		},
		NextStatus: status,
		NextPhase: sql.NullString{
			String: next.Phase,
			Valid:  true,
		},
		Progress: workflow.Encode(next),
	}))
}

func FailedCaptureReferences(ctx context.Context, db store.TransactionalDB, source ResourceStep) ([]workflow.StepInputRef, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) ([]workflow.StepInputRef, error) {
		return FailedCaptureReferencesInTx(ctx, tx, source)
	})
}

func FailedCaptureReferencesInTx(ctx context.Context, database *sql.Tx, source ResourceStep) ([]workflow.StepInputRef, error) {
	ids, err := VMCaptureSteps(ctx, database, source.Candidate)
	if err != nil {
		return nil, err
	}
	var refs []workflow.StepInputRef
	for _, id := range ids {
		capture, err := LoadCaptureInTx(ctx, database, id)
		if err != nil {
			return nil, err
		}
		if !workflow.IsTerminal(capture.Status) || capture.Input.Source.OperationID != source.OperationID || capture.Input.Source.Hash != source.Hash || capture.Input.Request.ExpectedInstance != source.State.Witness {
			return nil, fmt.Errorf("release capture user lacks original terminal generation proof")
		}
		if capture.Status == "failed" {
			if capture.State.ResumeRequired || capture.State.Error == "" {
				return nil, fmt.Errorf("release capture failure has unresolved source resume")
			}
			refs = append(refs, workflow.StepInputRef{
				OperationID: id,
				InputHash:   capture.Hash,
			})
		}
	}
	return refs, nil
}

func PendingPublishedCaptures(ctx context.Context, db store.TransactionalDB, source ResourceStep) ([]workflow.StepInputRef, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) ([]workflow.StepInputRef, error) {
		return PendingPublishedCapturesInTx(ctx, tx, source)
	})
}

func PendingPublishedCapturesInTx(ctx context.Context, database *sql.Tx, source ResourceStep) ([]workflow.StepInputRef, error) {
	ids, err := VMCaptureSteps(ctx, database, source.Candidate)
	if err != nil {
		return nil, err
	}
	var refs []workflow.StepInputRef
	for _, id := range ids {
		capture, err := LoadCaptureInTx(ctx, database, id)
		if err != nil {
			return nil, err
		}
		if capture.Status != "succeeded" || capture.State.Phase != "complete" || capture.State.ResumeRequired || capture.Input.Source.OperationID != source.OperationID || capture.Input.Source.Hash != source.Hash || capture.Input.Request.ExpectedInstance != source.State.Witness {
			return nil, fmt.Errorf("rollback capture user lacks original published generation proof")
		}
		refs = append(refs, workflow.StepInputRef{
			OperationID: id,
			InputHash:   capture.Hash,
		})
	}
	return refs, nil
}
