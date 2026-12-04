package workflow

import (
	"context"
	"database/sql"

	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow/internal/dbgen"
)

// StepInputRef identifies the frozen input of a workflow step. The referring
// field determines the step kind.
type StepInputRef struct {
	OperationID string `json:"operation_id"`
	InputHash   string `json:"input_hash"`
}

// PhaseIntent binds frozen workflow input to its initial progress.
type PhaseIntent struct {
	OperationID         string
	StepKey             string
	Action              string
	CandidateResourceID string
	ExpectedInstance    string
	Status              string
	Phase               string
	SnapshotID          string
	Input               []byte
	Progress            []byte
	// ImageDigest is the frozen image identity this step keeps alive. It is an
	// empty string for steps without an image dependency.
	ImageDigest string
	// SourceVMID is the frozen source VM of a capture step; the step column, not
	// the captured generation, answers which VM the capture still holds.
	SourceVMID string
}

func InsertPhaseStep(ctx context.Context, tx *sql.Tx, intent PhaseIntent) error {
	return store.RequireOne(dbgen.New(tx).InsertPhaseStep(ctx, dbgen.InsertPhaseStepParams{
		OperationID:         intent.OperationID,
		StepKey:             intent.StepKey,
		Action:              intent.Action,
		InputHash:           Digest(intent.Input),
		Input:               intent.Input,
		CandidateResourceID: intent.CandidateResourceID,
		ExpectedInstance:    intent.ExpectedInstance,
		Status:              intent.Status,
		Phase: sql.NullString{
			String: intent.Phase,
			Valid:  true,
		},
		ResultSnapshotID: intent.SnapshotID,
		Progress:         intent.Progress,
		ImageDigest:      intent.ImageDigest,
		SourceVmID:       intent.SourceVMID,
	}))
}

// PhaseChange binds a successor to the exact live predecessor.
type PhaseChange struct {
	OperationID      string
	StepKey          string
	InputHash        string
	PreviousStatus   string
	PreviousPhase    string
	PreviousSnapshot string
	NextStatus       string
	NextPhase        string
	NextSnapshot     string
}

func AdvancePhase(ctx context.Context, query store.DBTX, change PhaseChange) error {
	return store.RequireOne(dbgen.New(query).AdvancePhase(ctx, dbgen.AdvancePhaseParams{
		OperationID:    change.OperationID,
		StepKey:        change.StepKey,
		InputHash:      change.InputHash,
		PreviousStatus: change.PreviousStatus,
		PreviousPhase: sql.NullString{
			String: change.PreviousPhase,
			Valid:  true,
		},
		PreviousSnapshot: change.PreviousSnapshot,
		NextStatus:       change.NextStatus,
		NextPhase: sql.NullString{
			String: change.NextPhase,
			Valid:  true,
		},
		NextSnapshot: change.NextSnapshot,
	}))
}
