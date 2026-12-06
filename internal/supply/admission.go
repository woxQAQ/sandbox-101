package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/supply/internal/dbgen"
	"github.com/woxQAQ/haven/internal/workflow"
)

type supplyAdmission struct {
	Parent workflow.State
	Input  SupplyInput
	// Submitted carries the caller's raw command when admission normalized
	// Input.Command; the frozen request keeps both copies.
	Submitted  *workflow.Intent
	CallerRole string
	Role       string
}

// ProvisioningSpec returns the parent-authorized spec when provisioning
// precedes supply publication.
func (admission *supplyAdmission) ProvisioningSpec() (sandbox.ProvisionSpec, bool) {
	if admission == nil || admission.Input.Command.Action != "build" {
		return sandbox.ProvisionSpec{}, false
	}
	return admission.Input.Spec, true
}

func (admission *supplyAdmission) AdmitResource(ctx context.Context, tx *sql.Tx, request machine.ResourceAdmission) error {
	if admission == nil {
		return nil
	}
	child := request.Child
	input, parent := admission.Input, admission.Parent
	existing, err := LoadSupply(ctx, tx, parent.ID)
	if errors.Is(err, sql.ErrNoRows) {
		action := input.Command.Action
		if action != "build" && action != "refill" {
			return fmt.Errorf("%w: new supply resource requires build or refill intent", errs.ErrInvalid)
		}
		if input.CreatedAt.IsZero() {
			return fmt.Errorf("%w: supply admission timestamp missing", errs.ErrInvalid)
		}
		if action == "refill" {
			blocked, err := refillBackoff(ctx, tx, refillPoolKey(input.Spec.TenantID, input.Spec.SnapshotID), input.CreatedAt)
			if err != nil {
				return err
			}
			if blocked {
				return fmt.Errorf("%w: warm refill backoff is active", errs.ErrExhausted)
			}
			published, err := machine.SnapshotPublished(ctx, tx, input.Spec.TenantID, input.Spec.SnapshotID)
			if err != nil {
				return err
			}
			if !published {
				return fmt.Errorf("%w: warm refill source is no longer published", errs.ErrConflict)
			}
			if input.WarmTarget < 1 {
				return fmt.Errorf("%w: warm refill target is missing", errs.ErrManualRecovery)
			}
			count, lookup := dbgen.New(tx).CountPoolTarget(ctx, refillPoolKey(input.Spec.TenantID, input.Spec.SnapshotID))
			if lookup != nil {
				return lookup
			}
			if count >= int64(input.WarmTarget) {
				return fmt.Errorf("%w: warm pool occupation reached target", errs.ErrExhausted)
			}
		}
		frozen := workflow.CommandRequest(input.Command)
		if admission.Submitted != nil {
			frozen.Submitted = admission.Submitted
		}
		payload := workflow.Encode(input)
		parent.Result.SandboxID = input.SandboxID
		parent.Result.VMID = child.Result.VMID
		if action == "refill" {
			parent.Result.SnapshotID = input.Spec.SnapshotID
		}
		operations := workflow.NewRepositoryInTx(tx)
		if err = operations.RecordAdmission(ctx, workflow.Admission{
			ID:         parent.ID,
			ScopeKind:  "tenant",
			ScopeID:    input.RequestTenantID,
			Key:        parent.Key,
			CallerRole: admission.CallerRole,
			Request:    frozen,
			Result:     parent.Result,
		}); err != nil {
			return err
		}
		if err = insertSupply(ctx, tx, parent.ID, action, input.candidate(), "pending", payload, SupplyState{
			Phase: "admitted",
		}); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else {
		if workflow.IsTerminal(existing.Status) || !reflect.DeepEqual(existing.Input, input) {
			return fmt.Errorf("%w: supply no longer owns resource admission", errs.ErrConflict)
		}
	}
	return machine.RegisterChildOperation(ctx, tx, machine.ChildOperationParent{
		OperationID: parent.ID,
		Role:        admission.Role,
	}, request)
}
