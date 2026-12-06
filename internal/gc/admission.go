package gc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func (c *Collector) Collect(ctx context.Context, principal auth.Principal, key string, options types.GCOptions) (types.GCReport, error) {
	var empty types.GCReport
	if !principal.Root || principal.TenantID == "" || principal.SandboxID != "" {
		return empty, fmt.Errorf("%w: not found", errs.ErrNotFound)
	}
	if c.store.ManualRecovery {
		return types.GCReport{
			DryRun:  options.DryRun,
			Blocked: true,
			Deferred: []types.GCItem{
				{
					Kind:   "recovery",
					Reason: "manual recovery mode has no complete ownership history",
				},
			},
		}, nil
	}
	if options.Batch == 0 {
		options.Batch = 16
	}
	if options.Budget == 0 {
		options.Budget = 2 * time.Second
	}
	if options.Batch < 1 || options.Batch > 1024 || options.Budget <= 0 {
		return empty, fmt.Errorf("%w: invalid GC batch or budget", errs.ErrInvalid)
	}
	unlock := c.nodeIdempotencyLocks.Lock(key)
	defer unlock()
	request := workflow.Request{
		Action: "gc",
		GC:     &options,
	}
	if !options.DryRun {
		if key == "" || len(key) > 256 {
			return empty, fmt.Errorf("%w: GC mutation requires key", errs.ErrInvalid)
		}
		if existing, found, err := workflow.NewRepository(c.store.Database).FindByIdempotencyKey(ctx, workflow.Scope{
			Kind: "node",
		}, key, request); found || err != nil {
			if err != nil {
				return empty, err
			}
			if !workflow.IsTerminal(existing.Status) {
				c.dispatcher.Dispatch(existing.ID)
			}
			return c.wait(ctx, principal, existing.ID)
		}
	}
	budgetCtx, cancel := context.WithTimeout(ctx, options.Budget)
	defer cancel()
	if !c.inventoryMu.TryLock() {
		return types.GCReport{
			DryRun: options.DryRun,
			Deferred: []types.GCItem{
				{
					Kind:   "busy",
					Reason: "another collector owns inventory",
				},
			},
		}, nil
	}
	defer c.inventoryMu.Unlock()
	if !c.imageArtifactsMu.TryLock() {
		return types.GCReport{
			DryRun: options.DryRun,
			Deferred: []types.GCItem{
				{
					Kind:   "busy",
					Reason: "artifact publication active",
				},
			},
		}, nil
	}
	report, err := c.inventory(budgetCtx)
	c.imageArtifactsMu.Unlock()
	report.DryRun = options.DryRun
	if err != nil {
		return report, err
	}
	if options.DryRun || report.Blocked {
		return report, nil
	}
	if len(report.Candidates) > options.Batch {
		for _, item := range report.Candidates[options.Batch:] {
			item.Reason = "batch limit"
			report.Deferred = append(report.Deferred, item)
		}
		report.Candidates = report.Candidates[:options.Batch]
	}
	if err = budgetCtx.Err(); err != nil {
		return report, err
	}
	deadline, _ := budgetCtx.Deadline()
	accepted := workflow.State{
		ID:     workflow.NewID("op-"),
		Key:    key,
		Status: "pending",
	}
	report.OperationID = accepted.ID
	stepInput := StepInput{
		RequestTenantID: principal.TenantID,
		Options:         options,
		Deadline:        deadline,
		Report:          report,
	}
	payload := workflow.Encode(stepInput)
	if err = store.WithWriteTxIf(ctx, c.store.Database, c.admissionGate.Check, func(tx *sql.Tx) error {
		operations := workflow.NewRepositoryInTx(tx)
		if err := operations.RecordAdmission(ctx, workflow.Admission{
			ID:        accepted.ID,
			ScopeKind: "node",
			Key:       key,
			Request:   request,
			Result:    accepted.Result,
		}); err != nil {
			return err
		}
		if err := workflow.InsertPhaseStep(ctx, tx, workflow.PhaseIntent{
			OperationID: accepted.ID,
			StepKey:     "gc",
			Action:      "gc",
			Input:       payload,
			Status:      "pending",
			Phase:       "admitted",
			Progress:    workflow.Encode(progressDoc{}),
		}); err != nil {
			return err
		}
		return c.fault("gc_admission_before_commit")
	}); err != nil {
		return report, err
	}
	c.dispatcher.Dispatch(accepted.ID)
	return c.wait(ctx, principal, accepted.ID)
}

func (c *Collector) wait(ctx context.Context, principal auth.Principal, id string) (types.GCReport, error) {
	_, err := c.operationMonitor.WaitManagement(ctx, principal, id)
	step, lookup := Load(context.Background(), c.store.Database, id)
	if lookup != nil {
		return types.GCReport{}, errors.Join(err, lookup)
	}
	return step.State.Report, err
}
