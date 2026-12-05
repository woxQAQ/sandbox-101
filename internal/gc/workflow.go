package gc

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/gc/internal/dbgen"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func (c *Collector) admitChild(ctx context.Context, parent Step, item types.GCItem) (workflow.State, string, error) {
	key := parent.OperationID + ":" + item.Kind + ":" + item.ID
	switch item.Kind {
	case "image_work", "image_cache":
		result, err := c.images.CollectCandidate(ctx, auth.Principal{
			Root:     true,
			TenantID: parent.Input.RequestTenantID,
		}, key, item)
		return result, "", err
	case "supply":
		source, err := supply.LoadSupply(ctx, c.store.Database, item.ID)
		if err != nil {
			return workflow.State{}, "", err
		}
		if source.Hash != item.Proof {
			return workflow.State{}, "", fmt.Errorf("%w: GC frozen supply input changed", errs.ErrManualRecovery)
		}
		result, err := c.supply.AdmitSupplyCleanup(ctx, auth.Principal{
			Root:     true,
			TenantID: parent.Input.RequestTenantID,
		}, key, supply.SupplyCleanupRequest{
			OperationID: item.ID,
		})
		return result, "", err
	case "snapshot":
		result, err := c.snapshots.AdmitSnapshotDeleteIf(ctx, machine.SnapshotDeleteRequest{
			TenantID:   item.TenantID,
			Key:        key,
			SnapshotID: item.ID,
		}, func(tx *sql.Tx, source machine.SnapshotSource) error {
			if workflow.Digest(workflow.Encode(source.Snapshot)) != item.Proof {
				return fmt.Errorf("%w: GC frozen snapshot input changed", errs.ErrManualRecovery)
			}
			eligible, reason, err := snapshotCandidate(ctx, tx, source)
			if err != nil {
				return err
			}
			if !eligible {
				return fmt.Errorf("%w: snapshot no longer collectible: %s", errs.ErrConflict, reason)
			}
			return nil
		})
		return result, item.TenantID, err
	case "raw_capture":
		capture, err := machine.LoadCapture(ctx, c.store.Database, item.ID)
		if err != nil {
			return workflow.State{}, "", err
		}
		if capture.Hash != item.Proof {
			return workflow.State{}, "", fmt.Errorf("%w: GC frozen raw capture changed", errs.ErrManualRecovery)
		}
		result, err := c.raw.Admit(ctx, sandbox.CaptureCleanupRequest{
			TenantID:           item.TenantID,
			Key:                key,
			CaptureOperationID: item.ID,
			StopOperationID:    item.OperationID,
		}, nil)
		return result, item.TenantID, err
	default:
		return workflow.State{}, "", fmt.Errorf("%w: unsupported GC candidate", errs.ErrInvalid)
	}
}

func (c *Collector) run(step Step) error {
	if workflow.IsTerminal(step.Status) {
		return nil
	}
	ctx, cancel := context.WithDeadline(c.ctx, step.Input.Deadline)
	defer cancel()
	if !c.imageArtifactsMu.TryLock() {
		step.State.Report.Deferred = append(step.State.Report.Deferred, types.GCItem{
			Kind:   "busy",
			Reason: "artifact publication active",
		})
		step.State.Next = len(step.Input.Report.Candidates)
	} else {
		c.imageArtifactsMu.Unlock()
		for step.State.Next < len(step.Input.Report.Candidates) {
			item := step.Input.Report.Candidates[step.State.Next]
			if ctx.Err() != nil {
				for _, remaining := range step.Input.Report.Candidates[step.State.Next:] {
					remaining.Reason = "pass context budget elapsed"
					step.State.Report.Deferred = append(step.State.Report.Deferred, remaining)
				}
				step.State.Next = len(step.Input.Report.Candidates)
				break
			}
			if item.Kind == "credential_secret" {
				if err := c.collectCredentialSecret(ctx, item); err == nil {
					step.State.Report.Collected = append(step.State.Report.Collected, item)
				} else {
					item.Reason = "credential version retained; still referenced or deletion unconfirmed"
					step.State.Report.Deferred = append(step.State.Report.Deferred, item)
				}
			} else {
				child, scope, err := c.admitChild(ctx, step, item)
				if child.ID != "" {
					item.OperationID = child.ID
					if err == nil {
						if scope == "" {
							_, err = c.operationMonitor.WaitManagement(ctx, auth.Principal{
								Root: true,
							}, child.ID)
						} else {
							_, err = c.operationMonitor.Wait(ctx, auth.Principal{
								TenantID: scope,
							}, child.ID)
						}
					}
				}
				if err == nil && child.ID != "" {
					step.State.Report.Collected = append(step.State.Report.Collected, item)
				} else {
					item.Reason = "candidate retained; child admission or completion unconfirmed"
					step.State.Report.Deferred = append(step.State.Report.Deferred, item)
				}
			}
			step.State.Next++
			if err := c.save(step, false); err != nil {
				return err
			}
			step.Status = "running"
		}
	}
	step.State.Report.FinishedAt = time.Now().UTC()
	return c.save(step, true)
}

func (c *Collector) save(step Step, complete bool) error {
	return store.WithWriteTx(c.ctx, c.store.Database, func(tx *sql.Tx) error {
		operations := workflow.NewInTx(tx)
		queries := dbgen.New(tx)
		status, phase, finished := "running", "collecting", ""
		if complete {
			status, phase, finished = "succeeded", "complete", step.State.Report.FinishedAt.Format(time.RFC3339Nano)
		}
		if err := store.RequireOne(queries.TransitionGC(c.ctx, dbgen.TransitionGCParams{
			OperationID:    step.OperationID,
			InputHash:      step.Hash,
			PreviousStatus: step.Status,
			NextStatus:     status,
			CompletedAt:    finished,
			Progress: workflow.Encode(progressDoc{
				Next:      step.State.Next,
				Collected: step.State.Report.Collected[len(step.Input.Report.Collected):],
				Deferred:  step.State.Report.Deferred[len(step.Input.Report.Deferred):],
			}),
			NextPhase: sql.NullString{
				String: phase,
				Valid:  true,
			},
		})); err != nil {
			return err
		}
		if complete {
			if err := operations.MarkSucceeded(c.ctx, step.OperationID); err != nil {
				return err
			}
		}
		return nil
	})
}
