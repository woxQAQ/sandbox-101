package supply

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply/internal/dbgen"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

func (s *Supply) runRefill(step SupplyStep) error {
	childOp, err := s.runChildOperation(step.OperationID, "clone")
	if err != nil {
		return err
	}
	source, err := machine.LoadResourceStep(s.ctx, s.store.Database, childOp.ID)
	if err != nil {
		return err
	}
	reservation, status, err := LoadPoolReservation(s.ctx, s.store.Database, step.OperationID)
	if err != nil {
		return err
	}
	if status != "pending" || reservation.Source.OperationID != source.OperationID || reservation.Source.InputHash != source.Hash || source.Status != "succeeded" || source.State.Witness == "" || source.Input.SlotBudget != (tenant.SlotBudget{
		Kind:  "sandbox_slot",
		Units: 0,
	}) {
		return fmt.Errorf("refill source differs from the original warm member")
	}
	return s.vmLifecycleLocks.With(source.Candidate, func() error {
		return s.publishWarm(step, source, reservation)
	})
}

func (s *Supply) publishWarm(step SupplyStep, source machine.ResourceStep, reservation PoolReservation) error {
	if err := s.backend.SetNetworkEnabled(s.ctx, source.Input.Resource, false); err != nil {
		return err
	}
	observed, err := s.backend.Inspect(s.ctx, source.Input.Resource)
	if err != nil {
		return err
	}
	if !observed.Alive || !observed.Booted || observed.Network {
		return fmt.Errorf("%w: warm source readiness/network verification failed", errs.ErrConflict)
	}
	if s.guest == nil {
		return fmt.Errorf("%w: guest effects unavailable", errs.ErrInvalid)
	}
	if err = s.guest.Info(s.ctx, source.Input.Resource); err != nil {
		return err
	}
	// Keep publication commit and queue insertion atomic with respect to
	// WarmRetirements so a reader cannot observe a committed holder before it
	// enters the ready queue.
	s.warmPublishMu.Lock()
	defer s.warmPublishMu.Unlock()
	var target WarmTarget
	var configured, published bool
	if err := store.WithWriteTx(s.ctx, s.store.Database, func(tx *sql.Tx) error {
		current, err := LoadSupply(s.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, step) {
			return fmt.Errorf("refill current intent changed")
		}
		original, state, err := LoadPoolReservationInTx(s.ctx, tx, step.OperationID)
		if err != nil {
			return err
		}
		if state != "pending" || !reflect.DeepEqual(original, reservation) {
			return fmt.Errorf("refill pending pool responsibility changed")
		}
		if err := s.proofs.VerifyGeneration(s.ctx, tx, source); err != nil {
			return err
		}
		currentVM, err := machine.LoadVM(s.ctx, tx, source)
		if err != nil {
			return err
		}
		vm, instance, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
		if owner != "" || instance != source.State.Witness || !vm.Verified || !vm.AgentReady || vm.Deleting {
			return fmt.Errorf("refill candidate ownership changed")
		}
		reservation.Instance = source.State.Witness
		result, err := workflow.NewRepositoryInTx(tx).LiveResult(s.ctx, step.OperationID)
		if err != nil {
			return err
		}
		result.VMID = reservation.VMID
		result.ResourceReady = true
		completed := SupplyState{
			Phase:      "complete",
			SnapshotID: reservation.SnapshotID,
			FinishedAt: time.Now().UTC(),
		}
		if err := transitionSupply(s.ctx, tx, step, completed, "succeeded"); err != nil {
			return err
		}
		if _, _, err := verifyReadyWarm(s.ctx, s.proofs, tx, step.OperationID); err != nil {
			return err
		}
		target, configured = s.warmTarget(reservation.TenantID, reservation.SnapshotID)
		published, err = machine.SnapshotPublished(s.ctx, tx, reservation.TenantID, reservation.SnapshotID)
		if err != nil {
			return err
		}
		if err := s.fault("warm_publication_before_commit"); err != nil {
			return err
		}
		return s.finalizer.Apply(s.ctx, tx, workflow.SucceedWithResult(step.OperationID, result))
	}); err != nil {
		return err
	}
	// Even an excess clone retains its completion witness for ordinary cleanup.
	if configured && published {
		s.warmQueue.publish(step.OperationID, target)
	}
	return nil
}

// refillBackoff reads the pool key's recent supply attempts and reports whether
// a retry must wait. Query or decode failures keep the caller conservative.
func refillBackoff(ctx context.Context, database store.DBTX, poolKey string, now time.Time) (bool, error) {
	attempts, err := dbgen.New(database).ListRefillAttempts(ctx, poolKey)
	if err != nil {
		return true, err
	}
	failures := 0
	var latest time.Time
	for _, attempt := range attempts {
		if attempt.Status == "succeeded" {
			break
		}
		if failures == 0 {
			if attempt.CompletedAt == "" {
				var intent SupplyInput
				if err = json.Unmarshal(attempt.Input, &intent); err != nil {
					return true, err
				}
				latest = intent.CreatedAt
			} else if latest, err = time.Parse(time.RFC3339Nano, attempt.CompletedAt); err != nil {
				return true, err
			}
		}
		failures++
	}
	if failures == 0 {
		return false, nil
	}
	delay := time.Second << min(failures-1, 8)
	return now.Before(latest.Add(delay)), nil
}

// RefillReady considers node-configured warm targets and admits only missing
// warm supply. Full pools and active backoff create no intent; admission
// rechecks capacity and the published snapshot.
func (s *Supply) RefillReady(ctx context.Context) error {
	var failures []error
	for _, target := range s.configuredWarmTargets() {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		published, err := machine.SnapshotPublished(ctx, s.store.Database, target.TenantID, target.SnapshotID)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if !published {
			continue
		}
		count, err := dbgen.New(s.store.Database).CountPoolTarget(ctx, refillPoolKey(target.TenantID, target.SnapshotID))
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if count >= int64(target.Target) {
			continue
		}
		blocked, err := refillBackoff(ctx, s.store.Database, refillPoolKey(target.TenantID, target.SnapshotID), time.Now().UTC())
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if blocked {
			continue
		}
		_, err = s.AdmitRefill(ctx, auth.Principal{
			Root:     true,
			TenantID: target.TenantID,
		}, "refill:"+workflow.NewID(""), workflow.Intent{
			Action:     "refill",
			SnapshotID: target.SnapshotID,
		})
		if err != nil && !errors.Is(err, errs.ErrExhausted) && !errors.Is(err, errs.ErrConflict) {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
