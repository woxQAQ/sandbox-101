package gc

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/gc/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// StepInput freezes the admitted GC pass options, deadline, and initial inventory report.
type StepInput struct {
	RequestTenantID string          `json:"request_tenant_id"`
	Options         types.GCOptions `json:"options"`
	Deadline        time.Time       `json:"deadline"`
	Report          types.GCReport  `json:"report"`
}

// StepProgress tracks the durable candidate cursor and accumulated outcomes of a GC pass.
type StepProgress struct {
	Next   int            `json:"next"`
	Report types.GCReport `json:"report"`
}

// progressDoc is the GC step's durable payload: the candidate cursor and the
// outcomes added by candidate processing. The candidate list and the
// inventory-phase report stay in the input.
type progressDoc struct {
	Next      int            `json:"next"`
	Collected []types.GCItem `json:"collected,omitempty"`
	Deferred  []types.GCItem `json:"deferred,omitempty"`
}

type Step struct {
	OperationID string
	Hash        string
	Status      string
	Input       StepInput
	State       StepProgress
}

// Validate verifies the frozen input checksum, progress document, and cursor invariants of a GC step.
func Validate(ctx context.Context, database store.TransactionalDB, id string) error {
	_, err := Load(ctx, database, id)
	return err
}

func Load(ctx context.Context, database store.TransactionalDB, id string) (Step, error) {
	return store.WithReadTx(ctx, database, func(tx *sql.Tx) (Step, error) {
		return readStep(ctx, tx, id)
	})
}

func readStep(ctx context.Context, database *sql.Tx, id string) (Step, error) {
	step := Step{
		OperationID: id,
	}
	record, err := dbgen.New(database).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "gc",
	})
	if err != nil {
		record = dbgen.GetStepRow{}
	}
	payload := record.Input
	action, candidate, expected := record.Action, record.CandidateResourceID, record.ExpectedInstance
	step.Hash, step.Status = record.InputHash, record.Status
	if err != nil {
		return step, err
	}
	if workflow.Digest(payload) != step.Hash {
		return step, fmt.Errorf("GC input checksum changed")
	}
	if err = json.Unmarshal(payload, &step.Input); err != nil {
		return step, err
	}
	doc, present, err := store.UnmarshalDoc[progressDoc](record.Progress)
	if err != nil || !present {
		return step, fmt.Errorf("cannot read GC progress for %s: %v", id, err)
	}
	step.State.Next = doc.Next
	step.State.Report = step.Input.Report
	step.State.Report.Collected = append(step.State.Report.Collected, doc.Collected...)
	step.State.Report.Deferred = append(step.State.Report.Deferred, doc.Deferred...)
	if record.CompletedAt != "" {
		step.State.Report.FinishedAt, err = time.Parse(time.RFC3339Nano, record.CompletedAt)
		if err != nil {
			return step, err
		}
	}
	outcomes := len(doc.Collected) + len(doc.Deferred)
	if !workflow.IsTerminal(step.Status) && outcomes != step.State.Next {
		return step, fmt.Errorf("GC cursor differs from its durable outcomes")
	}
	if action != "gc" || candidate != "" || step.Input.Report.OperationID != id || expected != "" || step.State.Next < 0 || step.State.Next > len(step.Input.Report.Candidates) {
		return step, fmt.Errorf("GC durable progress identity changed")
	}
	return step, nil
}
