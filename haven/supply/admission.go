package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply/internal/dbgen"
)

type SupplyAdmission struct {
	Parent operation.State
	Input  SupplyInput
	MAC    string
	Role   string
}

func (admission *SupplyAdmission) ProvisioningTemplate() (TemplateRecord, bool) {
	if admission == nil || admission.Input.Command.Action != "template_build" {
		return TemplateRecord{}, false
	}
	return admission.Input.Template, true
}

func (admission *SupplyAdmission) AdmitResource(ctx context.Context, tx *sql.Tx, request machine.ResourceAdmission) error {
	if admission == nil {
		return nil
	}
	child := request.Child
	input, parent := admission.Input, admission.Parent
	existing, err := LoadSupply(ctx, tx, parent.ID)
	if errors.Is(err, sql.ErrNoRows) {
		if input.Command.Action != "template_build" && input.Command.Action != "refill" {
			return fmt.Errorf("%w: new supply resource requires build or refill intent", errs.ErrInvalid)
		}
		if input.CreatedAt.IsZero() {
			return fmt.Errorf("%w: supply admission timestamp missing", errs.ErrInvalid)
		}
		if input.Command.Action == "refill" {
			blocked, err := RefillBackoff(ctx, tx, input.Template.ID, input.CreatedAt)
			if err != nil {
				return err
			}
			if blocked {
				return fmt.Errorf("%w: template refill backoff is active", errs.ErrExhausted)
			}
			current, err := LoadOwnedTemplateInTx(ctx, tx, input.Template.TenantID, input.Template.ID)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(current, input.Template) || current.TargetWarm < 1 || current.SnapshotID == "" {
				return fmt.Errorf("%w: refill template version changed", errs.ErrConflict)
			}
			count, lookup := dbgen.New(tx).CountTemplateReservations(ctx, current.ID)
			if lookup != nil {
				return lookup
			}
			if count >= int64(current.TargetWarm) {
				return fmt.Errorf("%w: template pool occupation reached target", errs.ErrExhausted)
			}
		}
		frozen := operation.CommandRequest(input.Command)
		payload := operation.Encode(input)
		parent.Result.TemplateID = input.Template.ID
		parent.Result.SandboxID = input.SandboxID
		parent.Result.VMID = child.Result.VMID
		operations := operation.NewInTx(tx)
		if err = operations.RecordAdmission(ctx, operation.Admission{
			ID:        parent.ID,
			ScopeKind: "tenant",
			ScopeID:   input.RequestTenantID,
			Key:       parent.Key,
			Request:   frozen,
			Status:    "pending",
			Result:    parent.Result,
		}); err != nil {
			return err
		}
		if err = operations.RecordCommandMAC(ctx, parent.ID, admission.MAC); err != nil {
			return err
		}
		if err = insertSupply(ctx, tx, parent.ID, input.Command.Action, input.Template.ID, "pending", payload, SupplyState{
			Phase: "admitted",
		}); err != nil {
			return err
		}
		if err = quota.AddResourceReference(ctx, tx, quota.ResourceReference{
			Kind:       "image",
			ID:         input.Template.Config.Image,
			HolderKind: "step",
			HolderID:   parent.ID + ":supply",
		}); err != nil {
			return err
		}
		if input.Command.Action == "template_build" {
			if err = input.Template.reservePublication(ctx, tx, input.Previous, parent.ID); err != nil {
				return err
			}
		} else {
			resource, err := machine.LoadResourceStepInTx(ctx, tx, child.ID)
			if err != nil {
				return err
			}
			reservation := PoolReservation{
				Template:  input.Template,
				SandboxID: input.SandboxID,
				VMID:      child.Result.VMID,
				Source: ownership.GenerationRef{
					OperationID: child.ID,
					InputHash:   resource.Hash,
				},
				CreatedAt: input.CreatedAt,
			}
			if err = store.RequireOne(dbgen.New(tx).InsertReservation(ctx, dbgen.InsertReservationParams{
				OperationID:       parent.ID,
				TemplateID:        reservation.Template.ID,
				TemplateVersion:   reservation.Template.Version,
				VmID:              reservation.VMID,
				SandboxID:         reservation.SandboxID,
				SourceOperationID: reservation.Source.OperationID,
				SourceInputHash:   reservation.Source.InputHash,
				CreatedAtUnixNs:   reservation.CreatedAt.UnixNano(),
			})); err != nil {
				return err
			}
		}
	} else if err != nil {
		return err
	} else {
		if operation.IsTerminal(existing.Status) || !reflect.DeepEqual(existing.Input, input) {
			return fmt.Errorf("%w: supply no longer owns resource admission", errs.ErrConflict)
		}
		if input.Command.Action == "template_build" && admission.Role != "release" && admission.Role != "discard" {
			intent, lookup := dbgen.New(tx).GetIntent(ctx, input.Template.ID)
			if lookup != nil {
				return lookup
			}
			if intent.TenantID != input.Template.TenantID || intent.CandidateOperationID != parent.ID {
				return fmt.Errorf("%w: template intent was superseded", errs.ErrConflict)
			}
		}
	}
	return machine.RegisterChildOperation(ctx, tx, machine.ChildOperationParent{
		OperationID: parent.ID,
		Role:        admission.Role,
	}, request)
}
