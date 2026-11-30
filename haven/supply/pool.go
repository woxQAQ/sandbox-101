package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply/internal/dbgen"
	"github.com/woxQAQ/haven/types"
)

// PoolReservation is the frozen identity of one warm pool member. The persisted
// identity is the refill step plus its clone generation and warm VM reference;
// the ready queue itself lives in this process.
type PoolReservation struct {
	TenantID   string                  `json:"tenant_id"`
	SnapshotID string                  `json:"snapshot_id"`
	SandboxID  string                  `json:"sandbox_id"`
	VMID       string                  `json:"vm_id"`
	Source     ownership.GenerationRef `json:"source"`
	Instance   string                  `json:"instance,omitempty"`
	CreatedAt  time.Time               `json:"created_at"`
}

// LoadPoolReservation reconstructs one warm member from its refill step, clone
// generation and warm reference. The returned status distinguishes pending and
// failed supply from a ready member and from one already selected by a claim.
func LoadPoolReservation(ctx context.Context, query store.DBTX, refillID string) (PoolReservation, string, error) {
	var member PoolReservation
	step, err := LoadSupply(ctx, query, refillID)
	if err != nil {
		return member, "", err
	}
	member = PoolReservation{
		TenantID:   step.Input.Spec.TenantID,
		SnapshotID: step.Input.Spec.SnapshotID,
		SandboxID:  step.Input.SandboxID,
		CreatedAt:  step.Input.CreatedAt,
	}
	var child machine.ChildOperation
	var childStatus string
	if tx, ok := query.(*sql.Tx); ok {
		child, childStatus, err = machine.LoadChildOperationInTx(ctx, tx, refillID, "clone")
	} else if database, ok := query.(store.TransactionalDB); ok {
		child, childStatus, err = machine.LoadChildOperation(ctx, database, refillID, "clone")
	} else {
		err = fmt.Errorf("warm pool lookup requires a transaction or database")
	}
	if errors.Is(err, sql.ErrNoRows) {
		if operation.IsTerminal(step.Status) {
			return member, "failed", nil
		}
		return member, "pending", nil
	}
	if err != nil {
		return member, "", err
	}
	var source machine.ResourceStep
	if tx, ok := query.(*sql.Tx); ok {
		source, err = machine.LoadResourceStepInTx(ctx, tx, child.ID)
	} else if database, ok := query.(store.TransactionalDB); ok {
		source, err = machine.LoadResourceStep(ctx, database, child.ID)
	} else {
		err = fmt.Errorf("warm pool lookup requires a transaction or database")
	}
	if err != nil {
		return member, "", err
	}
	member.Source = ownership.GenerationRef{OperationID: child.ID, InputHash: source.Hash}
	member.VMID = source.Candidate
	member.Instance = source.State.Witness
	if step.Status == "failed" {
		return member, "cleanup", nil
	}
	if !operation.IsTerminal(step.Status) || childStatus != "succeeded" {
		return member, "pending", nil
	}
	count, err := dbgen.New(query).CountWarmHolder(ctx, refillID)
	if err != nil {
		return member, "", err
	}
	if count > 0 {
		return member, "ready", nil
	}
	claims, err := dbgen.New(query).CountWarmClaimAnchor(ctx, refillID)
	if err != nil {
		return member, "", err
	}
	if claims > 0 {
		return member, "selected", nil
	}
	pending, err := dbgen.New(query).CountPendingCleanupIntent(ctx, dbgen.CountPendingCleanupIntentParams{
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

// WarmRef names one ready warm member by its refill operation.
type WarmRef struct {
	Refill   string
	TenantID string
}

// ListWarmMembers enumerates ready members from their persisted warm references.
func (s *Supply) ListWarmMembers(ctx context.Context) ([]WarmRef, error) {
	holders, err := dbgen.New(s.store.Database).ListWarmHolders(ctx)
	if err != nil {
		return nil, err
	}
	var members []WarmRef
	for _, holder := range holders {
		reservation, status, err := LoadPoolReservation(ctx, s.store.Database, holder.RefillOperationID)
		if err != nil {
			return nil, err
		}
		if status == "ready" {
			members = append(members, WarmRef{Refill: holder.RefillOperationID, TenantID: reservation.TenantID})
		}
	}
	return members, nil
}

// SelectWarm verifies, before the caller's claim writes, that the pool member
// is still unclaimed and identical to the frozen reservation. The handoff
// itself is the warm_claim anchor plus the sandbox slot assignment written in
// the same transaction, so this check performs no reference mutation.
func SelectWarm(ctx context.Context, tx *sql.Tx, id string, reservation PoolReservation) error {
	current, status, err := LoadPoolReservation(ctx, tx, id)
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

// RequireRetiredWarm verifies an original refill no longer owns a warm VM.
func RequireRetiredWarm(ctx context.Context, tx *sql.Tx, id string) error {
	return RequireWarmRetired(ctx, tx, id)
}

// ObsoleteWarmCandidates preserves publication order and returns prior members
// whose pool key is no longer configured or exceeds its current target. Only
// verifiable members become candidates; an unreadable member retains budget.
func ObsoleteWarmCandidates(ctx context.Context, query store.DBTX, targets []WarmTarget) ([]types.GCItem, error) {
	holders, err := dbgen.New(query).ListWarmHolders(ctx)
	if err != nil {
		return nil, err
	}
	configured := func(tenant, snapshot string) (WarmTarget, bool) {
		for _, target := range targets {
			if target.TenantID == tenant && target.SnapshotID == snapshot {
				return target, true
			}
		}
		return WarmTarget{}, false
	}
	seen := map[string]int{}
	var candidates []types.GCItem
	for _, holder := range holders {
		reservation, status, err := LoadPoolReservation(ctx, query, holder.RefillOperationID)
		if err != nil {
			return candidates, err
		}
		if status != "ready" {
			continue
		}
		key := reservation.TenantID + "\x00" + reservation.SnapshotID
		seen[key]++
		target, found := configured(reservation.TenantID, reservation.SnapshotID)
		published, err := machine.SnapshotPublished(ctx, query, reservation.TenantID, reservation.SnapshotID)
		if err != nil {
			return candidates, err
		}
		if found && published && seen[key] <= target.Target {
			continue
		}
		original, err := LoadSupply(ctx, query, holder.RefillOperationID)
		if err != nil {
			return candidates, err
		}
		candidates = append(candidates, types.GCItem{
			Kind:     "supply",
			ID:       holder.RefillOperationID,
			TenantID: reservation.TenantID,
			Proof:    original.Hash,
		})
	}
	return candidates, nil
}

// VerifyReadyWarm verifies the original refill publication, generation, warm
// reference and zero-slot funding before a claim or collector can transfer it.
func VerifyReadyWarm(ctx context.Context, proofs machine.ResourceProofs, tx *sql.Tx, id string) (PoolReservation, machine.ResourceStep, error) {
	queries := dbgen.New(tx)
	reservation, status, err := LoadPoolReservation(ctx, tx, id)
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
	source, err := machine.LoadResourceStepInTx(ctx, tx, reservation.Source.OperationID)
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
	warmBudget := quota.SlotBudget{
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
	currentMachine, instance, owner, err := machine.LoadVMInTx(ctx, tx, source)
	if err != nil {
		return reservation, source, err
	}
	if owner != "" || instance != reservation.Instance || !currentMachine.Verified || !currentMachine.AgentReady || currentMachine.Deleting {
		return reservation, source, fmt.Errorf("warm current resource ownership changed")
	}
	warm, err := queries.CountWarmIdentity(ctx, dbgen.CountWarmIdentityParams{
		VmID:              reservation.VMID,
		RefillOperationID: id,
		PoolKey:           refillPoolKey(reservation.TenantID, reservation.SnapshotID),
	})
	if err != nil || warm != 1 {
		return reservation, source, fmt.Errorf("warm responsibility incomplete: %v", err)
	}
	checks := []struct {
		read func() (int64, error)
		want int64
	}{
		{func() (int64, error) {
			return machine.CountVMOwnerHolders(ctx, tx, reservation.VMID)
		}, 1},
		{func() (int64, error) {
			return queries.CountWarmIdentity(ctx, dbgen.CountWarmIdentityParams{
				VmID:              reservation.VMID,
				RefillOperationID: id,
				PoolKey:           refillPoolKey(reservation.TenantID, reservation.SnapshotID),
			})
		}, 1},
		{func() (int64, error) {
			return quota.CountMatchingCost(ctx, tx, quota.Cost{
				CostIdentity: quota.CostIdentity{
					TenantID:        reservation.TenantID,
					Kind:            "sandbox_slot",
					Key:             reservation.SandboxID,
					SourceOperation: source.Input.SlotOperation,
				},
			})
		}, 1},
		{func() (int64, error) {
			return machine.CountCostHolder(ctx, tx, quota.CostIdentity{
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

	if count, err := machine.RetainedInstanceCount(ctx, tx, reservation.VMID); err != nil || count != 1 {
		return reservation, source, fmt.Errorf("warm responsibility incomplete: %v", err)
	}
	if count, err := machine.RetainedVersionCount(ctx, tx, reservation.VMID); err != nil || count != 1 {
		return reservation, source, fmt.Errorf("warm responsibility incomplete: %v", err)
	}
	return reservation, source, nil
}
