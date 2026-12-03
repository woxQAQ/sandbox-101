package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/store"
)

// captureAction is the durable action for both the request and its capture step.
const captureAction = "snapshot"

type CaptureBackend interface {
	InstanceInspector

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
	store        store.Handle
	ctx          context.Context
	storeWriteMu *sync.Mutex
	steps        vmSteps[CaptureStep]
	captureSlot  chan struct{}
	lifetime     *execution.Lifetime
	workers      *execution.Workers
	backend      CaptureBackend
	collaborator SandboxCollaborator
	safetyBytes  int64
	faultPoint   func(string) error
}

type CapturesDependencies struct {
	VMExecution
	Lifetime     *execution.Lifetime
	Backend      CaptureBackend
	Collaborator SandboxCollaborator
}

type CapturesOptions struct {
	SafetyBytes int64
	Fault       func(string) error
}

func NewCaptures(state *store.State, dependencies CapturesDependencies, options CapturesOptions) *Captures {
	return &Captures{
		store:        state.Handle(),
		ctx:          dependencies.Workers.Context(),
		storeWriteMu: dependencies.VMGuards.StoreWriteMu,
		steps: vmSteps[CaptureStep]{
			vmLifecycleLocks: dependencies.VMGuards.LifecycleLocks,
			load: func(ctx context.Context, id string) (CaptureStep, error) {
				return LoadCapture(ctx, state.Database(), id)
			},
		},
		captureSlot:  make(chan struct{}, 1),
		lifetime:     dependencies.Lifetime,
		workers:      dependencies.Workers,
		backend:      dependencies.Backend,
		collaborator: dependencies.Collaborator,
		safetyBytes:  options.SafetyBytes,
		faultPoint:   options.Fault,
	}
}

func (c *Captures) fault(point string) error {
	if c.faultPoint != nil {
		return c.faultPoint(point)
	}
	return nil
}

func (c *Captures) validateStep(step ResourceStep) error {
	return ValidateResourceStep(c.store.Directory, step)
}

func (c *Captures) dispatch(id string) {
	if c.store.ManualRecovery {
		return
	}
	c.workers.Start(id, func() error {
		handled, err := c.Resume(id)
		if err != nil {
			return err
		}
		if !handled {
			return fmt.Errorf("capture lacks matching immutable step")
		}
		return nil
	})
}

func (c *Captures) Resume(id string) (bool, error) {
	if c.collaborator.ReadSandbox == nil {
		return false,

			fmt.Errorf("%w: required Captures capability port unavailable",
				errs.ErrManualRecovery,
			)
	}

	if c.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume capture", errs.ErrManualRecovery)
	}
	return c.steps.resume(c.ctx, id, c.runCapture)
}

type CaptureRequest struct {
	TenantID         string `json:"tenant_id"`
	Key              string `json:"key"`
	SandboxID        string `json:"sandbox_id"`
	ExpectedInstance string `json:"expected_instance"`
}

type CaptureInput struct {
	Request      CaptureRequest          `json:"request"`
	Source       ResourceStep            `json:"source"`
	Sandbox      ownership.SandboxRecord `json:"sandbox"`
	Snapshot     SnapshotRecord          `json:"snapshot"`
	Backend      string                  `json:"backend"`
	Architecture string                  `json:"architecture"`
	CPU          string                  `json:"cpu"`
}

type CaptureState struct {
	Phase           string                `json:"phase"`
	Boundary        *loom.CaptureBoundary `json:"boundary,omitempty"` // Recorded identities of the capture parent and publication directory.
	ResumeRequired  bool                  `json:"resume_required"`
	Captured        bool                  `json:"captured"`
	Materialized    bool                  `json:"materialized"`
	Files           map[string]string     `json:"files,omitempty"`
	ArtifactsSynced bool                  `json:"artifacts_synced"`
	Error           string                `json:"error,omitempty"`
}

type CaptureStep struct {
	OperationID string
	Hash        string
	Status      string
	Input       CaptureInput
	State       CaptureState
}

func (step CaptureStep) sourceVMID() string {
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
	if operation.Digest(input) != step.Hash {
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
	if action != captureAction || candidate != step.Input.Snapshot.ID || instance != step.Input.Request.ExpectedInstance || !loom.ValidResourceID(candidate, "snap-") {
		return step, fmt.Errorf("%w: capture identity changed", errs.ErrManualRecovery)
	}
	if record.SourceVmID != step.Input.Source.Candidate || record.ImageDigest != step.Input.Source.Input.Resource.Config.Image {
		return step, fmt.Errorf("%w: capture source VM or image identity disagrees with its frozen input", errs.ErrManualRecovery)
	}
	return step, nil
}
