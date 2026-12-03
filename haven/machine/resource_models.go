package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/types"
)

// QuotaDestination freezes the parent workflow that receives a resource slot.
type QuotaDestination struct {
	OperationID string `json:"operation_id"`
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	SnapshotID  string `json:"snapshot_id"`
}

// ResourceInput is the cross-domain intent; it is not a mutable VM record.
type ResourceInput struct {
	SlotAssignment         *ownership.StepInputRef  `json:"slot_assignment,omitempty"`
	SlotBudget             quota.SlotBudget         `json:"slot_budget"`
	FailureSlotDestination *QuotaDestination        `json:"failure_slot_destination,omitempty"`
	SlotDestination        *QuotaDestination        `json:"slot_destination,omitempty"`
	StopOperation          string                   `json:"stop_operation,omitempty"`
	Ancestors              []ownership.StepInputRef `json:"ancestors,omitempty"`
	DiskKey                string                   `json:"disk_key"`
	SlotOperation          string                   `json:"slot_operation"`
	RuntimeBytes           int64                    `json:"runtime_bytes"`
	BackingHolder          string                   `json:"backing_holder,omitempty"`
	RestoreMaterials       *loom.RestoreMaterials   `json:"restore_materials,omitempty"`
	Restore                *SnapshotSource          `json:"restore,omitempty"`
	Captures               []CaptureStep            `json:"captures,omitempty"`
	DiskIdentity           *loom.FileIdentity       `json:"disk_identity,omitempty"`
	Resource               loomtypes.Resource       `json:"resource"`
	Image                  host.ImageManifest       `json:"image"`
	TenantID               string                   `json:"tenant_id"`
	SandboxID              string                   `json:"sandbox_id"`
	SourceOperation        string                   `json:"source_operation,omitempty"`
}

type ResourceState struct {
	Materials      *loom.RestoreMaterials `json:"restore_materials,omitempty"`
	BackingReady   bool                   `json:"backing_ready,omitempty"`
	RestoreBlocked bool                   `json:"restore_blocked,omitempty"`
	DiskIdentity   *loom.FileIdentity     `json:"disk_identity,omitempty"`
	Observation    *loomtypes.Observation `json:"observation,omitempty"`
	Phase          string                 `json:"phase"`
	Witness        string                 `json:"result_instance,omitempty"`
	Error          string                 `json:"error,omitempty"`
}

type ResourceStep struct {
	OperationID      string
	Key              string
	Action           string
	Hash             string
	Status           string
	Candidate        string
	ExpectedInstance string
	Input            ResourceInput
	State            ResourceState
}

func LoadResourceStep(ctx context.Context, query store.TransactionalDB, id string) (ResourceStep, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (ResourceStep, error) {
		return LoadResourceStepInTx(ctx, tx, id)
	})
}

func LoadResourceStepInTx(ctx context.Context, tx *sql.Tx, id string) (ResourceStep, error) {
	q := dbgen.New(tx)
	row, err := q.GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "resource",
	})
	if err != nil {
		return ResourceStep{}, err
	}
	step := ResourceStep{
		OperationID:      row.OperationID,
		Key:              row.StepKey,
		Action:           row.Action,
		Status:           row.Status,
		Hash:             row.InputHash,
		Candidate:        row.CandidateResourceID,
		ExpectedInstance: row.ExpectedInstance,
	}
	input := row.Input
	if operation.Digest(input) != step.Hash {
		return step, fmt.Errorf("%w: resource step input checksum mismatch", errs.ErrManualRecovery)
	}
	if err = json.Unmarshal(input, &step.Input); err != nil {
		return step, fmt.Errorf("%w: invalid resource step input: %v", errs.ErrManualRecovery, err)
	}
	state, present, err := store.UnmarshalDoc[ResourceState](row.Progress)
	if err != nil {
		return step, fmt.Errorf("%w: resource progress unavailable for %s: %v", errs.ErrManualRecovery, id, err)
	}
	if !present {
		return step, fmt.Errorf("%w: resource progress missing for %s", errs.ErrManualRecovery, id)
	}
	if state.Phase != row.Phase.String {
		return step, fmt.Errorf("%w: resource step phase disagrees with its progress", errs.ErrManualRecovery)
	}
	step.State = state
	if step.Input.Resource.VMID != step.Candidate || step.Input.TenantID == "" || step.Input.SandboxID == "" || step.Input.Resource.Instance == "" {
		return step, fmt.Errorf("%w: resource step candidate proof missing", errs.ErrManualRecovery)
	}
	if row.ImageDigest != step.Input.Resource.Config.Image {
		return step, fmt.Errorf("%w: resource step image identity disagrees with its frozen input", errs.ErrManualRecovery)
	}
	return step, nil
}

func transitionResource(ctx context.Context, tx *sql.Tx, step ResourceStep, next ResourceState, status string) error {
	current, err := LoadResourceStepInTx(ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if current.Hash != step.Hash || !reflect.DeepEqual(current.State, step.State) {
		return fmt.Errorf("resource step %s changed before transition", step.OperationID)
	}
	if next.Materials != nil && !reflect.DeepEqual(step.Input.Resource, next.Materials.Resource) {
		return fmt.Errorf("restore materials belong to a different resource")
	}
	return store.RequireOne(dbgen.New(tx).TransitionResource(ctx, dbgen.TransitionResourceParams{
		OperationID:    step.OperationID,
		InputHash:      step.Hash,
		PreviousStatus: step.Status,
		NextStatus:     status,
		Progress:       operation.Encode(next),
		PreviousPhase: sql.NullString{
			String: step.State.Phase,
			Valid:  true,
		},
		NextPhase: sql.NullString{
			String: next.Phase,
			Valid:  true,
		},
	}))
}

type FreshRequest struct {
	TenantID string      `json:"tenant_id"`
	Key      string      `json:"key"`
	Image    string      `json:"image"`
	Shape    types.Shape `json:"shape"`
}

type ReleaseRequest struct {
	TenantID  string `json:"tenant_id"`
	Key       string `json:"key"`
	SandboxID string `json:"sandbox_id"`
}

type CloneRequest struct {
	TenantID   string `json:"tenant_id"`
	Key        string `json:"key"`
	SnapshotID string `json:"snapshot_id"`
}

type RestoreRequest struct {
	TenantID         string `json:"tenant_id"`
	Key              string `json:"key"`
	SandboxID        string `json:"sandbox_id"`
	SnapshotID       string `json:"snapshot_id"`
	ExpectedInstance string `json:"expected_instance"`
	StopOperationID  string `json:"stop_operation_id"`
}

type provisionRequest interface {
	FreshRequest | CloneRequest | RestoreRequest
	// operationRequest fixes the resource action and parameters used for replay.
	operationRequest() operation.Request
}

// NewProvisionOperationRequest binds the original resource parameters and optional tenant command.
func NewProvisionOperationRequest[T provisionRequest](request T, claim *operation.Intent) operation.Request {
	r := request.operationRequest()
	r.Command = claim
	return r
}

func (r FreshRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "claim",
		Resource: &operation.ResourceRequest{
			TenantID: r.TenantID,
			Key:      r.Key,
			Image:    r.Image,
			Shape:    r.Shape,
		},
	}
}

func (r CloneRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "clone",
		Resource: &operation.ResourceRequest{
			TenantID:   r.TenantID,
			Key:        r.Key,
			SnapshotID: r.SnapshotID,
		},
	}
}

func (r RestoreRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "restore",
		Resource: &operation.ResourceRequest{
			TenantID:         r.TenantID,
			Key:              r.Key,
			SandboxID:        r.SandboxID,
			SnapshotID:       r.SnapshotID,
			ExpectedInstance: r.ExpectedInstance,
			StopOperationID:  r.StopOperationID,
		},
	}
}

func (r ReleaseRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "release",
		Resource: &operation.ResourceRequest{
			TenantID:  r.TenantID,
			Key:       r.Key,
			SandboxID: r.SandboxID,
		},
	}
}

func (r StopRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "stop",
		Resource: &operation.ResourceRequest{
			TenantID:         r.TenantID,
			Key:              r.Key,
			SandboxID:        r.SandboxID,
			ExpectedInstance: r.ExpectedInstance,
		},
	}
}

func (r CaptureRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: captureAction,
		Resource: &operation.ResourceRequest{
			TenantID:         r.TenantID,
			Key:              r.Key,
			SandboxID:        r.SandboxID,
			ExpectedInstance: r.ExpectedInstance,
		},
	}
}

func (r CaptureCleanupRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "capture_cleanup",
		Resource: &operation.ResourceRequest{
			TenantID:          r.TenantID,
			Key:               r.Key,
			SourceOperationID: r.CaptureOperationID,
			StopOperationID:   r.StopOperationID,
		},
	}
}

func (r CaptureDiscardRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "capture_discard",
		Resource: &operation.ResourceRequest{
			TenantID:          r.TenantID,
			Key:               r.Key,
			SandboxID:         r.SandboxID,
			SourceOperationID: r.FailedOperationID,
			ExpectedInstance:  r.ExpectedInstance,
			StopOperationID:   r.StopOperationID,
		},
	}
}

func (r DiscardRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "discard",
		Resource: &operation.ResourceRequest{
			TenantID:          r.TenantID,
			Key:               r.Key,
			SandboxID:         r.SandboxID,
			ExpectedInstance:  r.ExpectedInstance,
			SourceOperationID: r.FailedOperationID,
		},
	}
}

func (r SnapshotDeleteRequest) operationRequest() operation.Request {
	return operation.Request{
		Action: "snapshot_delete",
		Resource: &operation.ResourceRequest{
			TenantID:   r.TenantID,
			Key:        r.Key,
			SnapshotID: r.SnapshotID,
		},
	}
}

// ResourceAdmission carries one child's frozen identity through the parent
// transaction. Its fields are required facts, not optional execution modes.
type ResourceAdmission struct {
	Child     operation.State
	Kind      string
	Candidate string
	Request   operation.Request
}

// ResourceParent joins a control workflow to a resource admission transaction.
// Implementations verify their frozen intent; Loom never receives this port.
type ResourceParent interface {
	// AdmitResource records the parent handoff in the resource admission transaction.
	AdmitResource(ctx context.Context, tx *sql.Tx, admission ResourceAdmission) error
}

func AdmitResourceParent(ctx context.Context, tx *sql.Tx, parent ResourceParent, request ResourceAdmission) error {
	if parent == nil {
		return nil
	}
	return parent.AdmitResource(ctx, tx, request)
}
