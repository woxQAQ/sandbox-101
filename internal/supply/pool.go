package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply/internal/dbgen"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// PoolReservation is the frozen identity of one warm pool member. The persisted
// identity is the refill step plus its clone generation and warm VM reference;
// the ready queue itself lives in this process.
type PoolReservation struct {
	TenantID   string                `json:"tenant_id"`
	SnapshotID string                `json:"snapshot_id"`
	SandboxID  string                `json:"sandbox_id"`
	VMID       string                `json:"vm_id"`
	Source     workflow.StepInputRef `json:"source"`
	Instance   string                `json:"instance,omitempty"`
	CreatedAt  time.Time             `json:"created_at"`
}

// LoadPoolReservation reconstructs one warm member from its refill step, clone
// generation and warm reference. The returned status distinguishes pending and
// failed supply from a ready member and from one already selected by a claim.
func LoadPoolReservation(ctx context.Context, db store.TransactionalDB, refillID string) (PoolReservation, string, error) {
	type result struct {
		reservation PoolReservation
		status      string
	}
	loaded, err := store.WithReadTx(ctx, db, func(tx *sql.Tx) (result, error) {
		reservation, status, err := LoadPoolReservationInTx(ctx, tx, refillID)
		return result{
			reservation: reservation,
			status:      status,
		}, err
	})
	return loaded.reservation, loaded.status, err
}

// LoadPoolReservationInTx reads the member and its handoff from the caller's snapshot.
func LoadPoolReservationInTx(ctx context.Context, tx *sql.Tx, refillID string) (PoolReservation, string, error) {
	step, err := LoadSupply(ctx, tx, refillID)
	if err != nil {
		return PoolReservation{}, "", err
	}
	return poolReservation(ctx, tx, step)
}

func poolReservation(ctx context.Context, tx *sql.Tx, step SupplyStep) (PoolReservation, string, error) {
	member := PoolReservation{
		TenantID:   step.Input.Spec.TenantID,
		SnapshotID: step.Input.Spec.SnapshotID,
		SandboxID:  step.Input.SandboxID,
		CreatedAt:  step.Input.CreatedAt,
	}
	child, childStatus, err := machine.LoadChildOperationInTx(ctx, tx, step.OperationID, "clone")
	if errors.Is(err, sql.ErrNoRows) {
		if workflow.IsTerminal(step.Status) {
			return member, "failed", nil
		}
		return member, "pending", nil
	}
	if err != nil {
		return member, "", err
	}
	source, err := machine.LoadResourceStep(ctx, tx, child.ID)
	if err != nil {
		return member, "", err
	}
	member.Source = workflow.StepInputRef{
		OperationID: child.ID,
		InputHash:   source.Hash,
	}
	member.VMID = source.Candidate
	member.Instance = source.State.Witness
	if step.Status == "failed" {
		cleanup, err := failedSupplyCleanupStatus(ctx, tx, step)
		if err != nil {
			return member, "", err
		}
		if cleanup == "done" {
			return member, "", sql.ErrNoRows
		}
		return member, "cleanup", nil
	}
	if !workflow.IsTerminal(step.Status) || childStatus != "succeeded" {
		return member, "pending", nil
	}
	count, err := dbgen.New(tx).CountWarmHolder(ctx, step.OperationID)
	if err != nil {
		return member, "", err
	}
	if count > 0 {
		return member, "ready", nil
	}
	claims, err := dbgen.New(tx).CountWarmClaimAnchor(ctx, step.OperationID)
	if err != nil {
		return member, "", err
	}
	if claims > 0 {
		return member, "selected", nil
	}
	pending, err := dbgen.New(tx).CountPendingCleanupIntent(ctx, dbgen.CountPendingCleanupIntentParams{
		ResourceKind: "supply_cleanup",
		ResourceID:   member.VMID,
	})
	if err != nil {
		return member, "", err
	}
	if pending > 0 {
		return member, "cleanup", nil
	}
	return member, "", sql.ErrNoRows
}

// warmRef identifies a completed refill and the snapshot supplying its pool.
type warmRef struct {
	Refill     string
	TenantID   string
	SnapshotID string
	Hash       string
}

// WarmRetirements finds durable warm holders outside the current published
// queues, and failed allocations whose pools are no longer supplied. An empty
// queue on startup naturally retires the previous process's ready members.
func (s *Supply) WarmRetirements(ctx context.Context) ([]string, error) {
	// Publication commits the holder and then updates the queue under this guard.
	// A reader between those two actions would retire a newly published member.
	s.warmPublishMu.Lock()
	defer s.warmPublishMu.Unlock()
	return store.WithReadTx(ctx, s.store.Database, func(tx *sql.Tx) ([]string, error) {
		queries := dbgen.New(tx)
		ids, err := queries.ListWarmHolders(ctx)
		if err != nil {
			return nil, err
		}
		failed, err := queries.ListFailedRefillPools(ctx)
		if err != nil || len(ids)+len(failed) == 0 {
			return nil, err
		}
		publishedPools := make(map[string]bool, len(s.opts.WarmTargets))
		keep := make(map[string]bool, len(ids))
		for _, target := range s.opts.WarmTargets {
			published, err := machine.SnapshotPublished(ctx, tx, target.TenantID, target.SnapshotID)
			if err != nil {
				return nil, err
			}
			if published {
				publishedPools[refillPoolKey(target.TenantID, target.SnapshotID)] = true
				for _, id := range s.warmQueue.candidates(target.TenantID, target.SnapshotID) {
					keep[id] = true
				}
			}
		}
		ids = slices.DeleteFunc(ids, func(id string) bool {
			return keep[id]
		})
		for _, refill := range failed {
			if !publishedPools[refill.PoolKey] {
				ids = append(ids, refill.OperationID)
			}
		}
		return ids, nil
	})
}

func listWarmMembers(ctx context.Context, tx *sql.Tx) ([]warmRef, error) {
	ids, err := dbgen.New(tx).ListWarmHolders(ctx)
	if err != nil {
		return nil, err
	}
	members := make([]warmRef, 0, len(ids))
	for _, id := range ids {
		step, err := LoadSupply(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		member, status, err := poolReservation(ctx, tx, step)
		if err != nil {
			return nil, err
		}
		if status != "ready" {
			return nil, fmt.Errorf("%w: warm holder %s lacks its completed refill and clone", errs.ErrManualRecovery, id)
		}
		members = append(members, warmRef{
			Refill:     id,
			TenantID:   member.TenantID,
			SnapshotID: member.SnapshotID,
			Hash:       step.Hash,
		})
	}
	return members, nil
}

// SelectWarm verifies, before the caller's claim writes, that the pool member
// is still unclaimed and identical to the frozen reservation. The handoff
// itself is the warm_claim anchor plus the sandbox slot assignment written in
// the same transaction, so this check performs no reference mutation.
func SelectWarm(ctx context.Context, tx *sql.Tx, id string, reservation PoolReservation) error {
	current, status, err := LoadPoolReservationInTx(ctx, tx, id)
	if err != nil {
		return err
	}
	if status != "ready" || current != reservation {
		return fmt.Errorf("%w: warm member changed before selection", errs.ErrConflict)
	}
	return nil
}

// RequireWarmRetired verifies the refill operation retains no warm reference:
// selection, retirement and supersession all converge on this proof.
func RequireWarmRetired(ctx context.Context, tx *sql.Tx, id string) error {
	count, err := dbgen.New(tx).CountWarmHolder(ctx, id)
	if err != nil || count != 0 {
		return fmt.Errorf("warm pool responsibility still retained: %v", err)
	}
	return nil
}

// ObsoleteWarmCandidates preserves publication order and returns prior members
// whose pool key is no longer configured or exceeds its current target. Only
// verifiable members become candidates; an unreadable member retains budget.
func ObsoleteWarmCandidates(ctx context.Context, tx *sql.Tx, targets []WarmTarget) ([]types.GCItem, error) {
	members, err := listWarmMembers(ctx, tx)
	if err != nil {
		return nil, err
	}
	remaining := make(map[string]int, len(targets))
	for _, target := range targets {
		remaining[refillPoolKey(target.TenantID, target.SnapshotID)] = target.Target
	}
	var candidates []types.GCItem
	for _, member := range members {
		published, err := machine.SnapshotPublished(ctx, tx, member.TenantID, member.SnapshotID)
		if err != nil {
			return nil, err
		}
		key := refillPoolKey(member.TenantID, member.SnapshotID)
		if published && remaining[key] > 0 {
			remaining[key]--
			continue
		}
		candidates = append(candidates, types.GCItem{
			Kind:     "supply",
			ID:       member.Refill,
			TenantID: member.TenantID,
			Proof:    member.Hash,
		})
	}
	return candidates, nil
}

// VerifyReadyWarm verifies the original refill publication, generation, warm
// reference and zero-slot funding before a claim or collector can transfer it.
func verifyReadyWarm(ctx context.Context, proofs sandbox.ResourceProofs, tx *sql.Tx, id string) (PoolReservation, machine.ResourceStep, error) {
	queries := dbgen.New(tx)
	reservation, status, err := LoadPoolReservationInTx(ctx, tx, id)
	if err != nil {
		return reservation, machine.ResourceStep{}, err
	}
	if status != "ready" || reservation.Instance == "" {
		return reservation, machine.ResourceStep{}, fmt.Errorf("%w: pool entry is not ready", errs.ErrConflict)
	}
	parent, err := LoadSupply(ctx, tx, id)
	if err != nil {
		return reservation, machine.ResourceStep{}, err
	}
	if parent.Status != "succeeded" || parent.State.Phase != "complete" || parent.Input.Command.Action != "refill" || parent.Input.Spec.SnapshotID != reservation.SnapshotID || parent.Input.Spec.TenantID != reservation.TenantID || parent.Input.SandboxID != reservation.SandboxID {
		return reservation, machine.ResourceStep{}, fmt.Errorf("warm refill publication changed")
	}
	source, err := machine.LoadResourceStep(ctx, tx, reservation.Source.OperationID)
	if err != nil {
		return reservation, source, err
	}
	if source.Hash != reservation.Source.InputHash || source.Status != "succeeded" {
		return reservation, source, fmt.Errorf("warm resource step differs from the successful refill source")
	}
	if source.State.Witness != reservation.Instance || source.Candidate != reservation.VMID {
		return reservation, source, fmt.Errorf("warm VM or instance differs from reservation")
	}
	input := source.Input
	if input.SandboxID != reservation.SandboxID || input.TenantID != reservation.TenantID {
		return reservation, source, fmt.Errorf("warm resource sandbox or tenant differs from reservation")
	}
	warmBudget := tenant.SlotBudget{
		Kind:  "sandbox_slot",
		Units: 0,
	}
	if input.SlotBudget != warmBudget {
		return reservation, source, fmt.Errorf("warm resource requires a zero-unit sandbox slot budget")
	}
	if input.Restore == nil || input.Restore.Snapshot.ID != reservation.SnapshotID {
		return reservation, source, fmt.Errorf("warm restore source differs from the pool snapshot")
	}
	if !input.Resource.Config.Equal(parent.Input.Spec.Config()) {
		return reservation, source, fmt.Errorf("warm resource configuration differs from the pool snapshot")
	}
	childOp, childStatus, err := machine.LoadChildOperationInTx(ctx, tx, id, "clone")
	if err != nil {
		return reservation, source, err
	}
	if childStatus != "succeeded" || childOp.ID != source.OperationID {
		return reservation, source, fmt.Errorf("warm clone link changed")
	}
	if err = proofs.VerifyGeneration(ctx, tx, source); err != nil {
		return reservation, source, err
	}
	currentVM, err := machine.LoadVM(ctx, tx, source)
	if err != nil {
		return reservation, source, err
	}
	currentMachine, instance, owner := currentVM.Record, currentVM.Instance, currentVM.Owner
	if owner != "" || instance != reservation.Instance || !currentMachine.Verified || !currentMachine.AgentReady || currentMachine.Deleting {
		return reservation, source, fmt.Errorf("warm current resource ownership changed")
	}
	checks := []struct {
		read func() (int64, error)
		want int64
	}{
		{func() (int64, error) {
			return sandbox.CountVMOwnerHolders(ctx, tx, reservation.VMID)
		}, 1},
		{func() (int64, error) {
			return queries.CountWarmIdentity(ctx, dbgen.CountWarmIdentityParams{
				VmID:              reservation.VMID,
				RefillOperationID: id,
				PoolKey:           refillPoolKey(reservation.TenantID, reservation.SnapshotID),
			})
		}, 1},
		{func() (int64, error) {
			return tenant.CountMatchingCost(ctx, tx, tenant.Cost{
				CostIdentity: tenant.CostIdentity{
					TenantID:        reservation.TenantID,
					Kind:            "sandbox_slot",
					Key:             reservation.SandboxID,
					SourceOperation: source.Input.SlotOperation,
				},
			})
		}, 1},
		{func() (int64, error) {
			return sandbox.CountCostHolder(ctx, tx, tenant.CostIdentity{
				TenantID:        reservation.TenantID,
				Kind:            "sandbox_slot",
				Key:             reservation.SandboxID,
				SourceOperation: source.Input.SlotOperation,
			}, machine.CostHolder{
				Kind: "active_use",
				ID:   "sandbox:" + reservation.SandboxID,
			})
		}, 1},
	}
	for _, check := range checks {
		if count, err := check.read(); err != nil || count != check.want {
			return reservation, source, fmt.Errorf("warm responsibility incomplete: %v", err)
		}
	}

	if count, err := machine.RetainedGenerationCount(ctx, tx, reservation.VMID); err != nil || count != 1 {
		return reservation, source, fmt.Errorf("warm responsibility incomplete (generations=%d): %v", count, err)
	}
	return reservation, source, nil
}
