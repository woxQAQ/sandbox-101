package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply/internal/dbgen"
)

// SupplyCleanup owns an independent collector for failed supply work or an
// unclaimed warm publication. Child services retain their original resource
// proofs; the collector retires its own pool and image custody only afterward.
type SupplyCleanup struct {
	store                store.Workflow
	ctx                  context.Context
	nodeID               string
	storeWriteMu         execution.Guard
	gate                 execution.AdmissionGate
	candidateVMLocks     execution.KeyedLocks[string]
	templateSupplyLocks  *execution.KeyedLocks[string]
	nodeIdempotencyLocks *operation.IdempotencyLocks
	workers              *execution.Workers
	proofs               machine.ResourceProofs
	stops                *machine.Stops
	captures             *machine.CaptureDiscard
	vmReclamation        *machine.VMReclamation
	ownership            CleanupOwnershipReader
	faultPoint           func(string) error
}

type SupplyCleanupDependencies struct {
	StoreWriteMu         execution.Guard
	TemplateSupplyLocks  *execution.KeyedLocks[string]
	NodeIdempotencyLocks *operation.IdempotencyLocks
	Gate                 execution.AdmissionGate
	Workers              *execution.Workers
	Proofs               machine.ResourceProofs
	Stops                *machine.Stops
	Captures             *machine.CaptureDiscard
	VMReclamation        *machine.VMReclamation
	Ownership            CleanupOwnershipReader
}

func NewSupplyCleanup(state *store.State, dependencies SupplyCleanupDependencies, fault func(string) error) *SupplyCleanup {
	return &SupplyCleanup{
		store: store.Workflow{
			Database:       state.Database(),
			Directory:      state.Directory(),
			ManualRecovery: state.ManualRecovery(),
			Checkpoint:     state.Checkpoint,
		},
		ctx:                  dependencies.Workers.Context(),
		nodeID:               state.Identity().Identity,
		storeWriteMu:         dependencies.StoreWriteMu,
		gate:                 dependencies.Gate,
		templateSupplyLocks:  dependencies.TemplateSupplyLocks,
		nodeIdempotencyLocks: dependencies.NodeIdempotencyLocks,
		workers:              dependencies.Workers,
		proofs:               dependencies.Proofs,
		stops:                dependencies.Stops,
		captures:             dependencies.Captures,
		vmReclamation:        dependencies.VMReclamation,
		ownership:            dependencies.Ownership,
		faultPoint:           fault,
	}
}

func (sc *SupplyCleanup) fault(point string) error {
	if sc.faultPoint != nil {
		return sc.faultPoint(point)
	}
	return nil
}

func (sc *SupplyCleanup) dispatch(id string) {
	if sc.store.ManualRecovery {
		return
	}
	sc.workers.Start(id, func() error {
		_, err := sc.Resume(id)
		return err
	})
}

func (sc *SupplyCleanup) Resume(id string) (bool, error) {
	if sc.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume supply cleanup", errs.ErrManualRecovery)
	}
	step, err := LoadSupplyCleanup(sc.ctx, sc.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	unlock := sc.candidateVMLocks.Lock(step.Input.Source.Candidate)
	defer unlock()
	step, err = LoadSupplyCleanup(sc.ctx, sc.store.Database, id)
	if err != nil {
		return true, err
	}
	return true, sc.runSupplyCleanup(step)
}

type SupplyCleanupAdmission struct {
	Parent SupplyCleanupStep
	Role   string
}

func (admission *SupplyCleanupAdmission) SupplyCleanupOperation() (string, bool) {
	if admission == nil {
		return "", false
	}
	return admission.Parent.OperationID, true
}

func (admission *SupplyCleanupAdmission) AdmitResource(ctx context.Context, tx *sql.Tx, request machine.ResourceAdmission) error {
	current, err := LoadSupplyCleanup(ctx, tx, admission.Parent.OperationID)
	if err != nil {
		return err
	}
	if operation.IsTerminal(current.Status) || current.Hash != admission.Parent.Hash || !reflect.DeepEqual(current.Input, admission.Parent.Input) {
		return fmt.Errorf("%w: supply cleanup admission changed", errs.ErrConflict)
	}
	return machine.RegisterChildOperation(ctx, tx, machine.ChildOperationParent{
		OperationID:      current.OperationID,
		Role:             admission.Role,
		ExpectedInstance: current.Input.Source.Input.Resource.Instance,
	}, request)
}

func (sc *SupplyCleanup) AdmitSupplyCleanup(ctx context.Context, principal authorization.Principal, key string, request SupplyCleanupRequest) (operation.State, error) {
	var empty operation.State
	if !principal.Root || principal.TenantID == "" || principal.SandboxID != "" || key == "" || len(key) > 256 || !loom.ValidResourceID(request.OperationID, "op-") {
		return empty, fmt.Errorf("%w: supply cleanup requires management authority, original operation and key", errs.ErrInvalid)
	}
	releaseKey := sc.nodeIdempotencyLocks.Lock(sc.nodeID, key)
	defer releaseKey()
	frozen := operation.Request{
		Action: "supply_cleanup",
		Resource: &operation.ResourceRequest{
			SourceOperationID: request.OperationID,
		},
	}
	if cached, found, err := operation.New(sc.store.Database).LookupForReplay(ctx, operation.Scope{
		Kind: "node",
		ID:   sc.nodeID,
	}, key, frozen); found || err != nil {
		if found && err == nil && !operation.IsTerminal(cached.Status) {
			sc.dispatch(cached.ID)
		}
		return cached, err
	}
	original, err := LoadSupply(ctx, sc.store.Database, request.OperationID)
	if err != nil {
		return empty, err
	}
	unlock := sc.templateSupplyLocks.TryLock(original.Input.Template.ID)
	if unlock == nil {
		return empty, fmt.Errorf("%w: supply workflow is active", errs.ErrConflict)
	}
	defer unlock()
	sc.storeWriteMu.Lock()
	defer sc.storeWriteMu.Unlock()
	if err = sc.gate.Check(); err != nil {
		return empty, err
	}
	tx, err := sc.store.Database.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	original, err = LoadSupply(ctx, tx, request.OperationID)
	if err != nil {
		return empty, err
	}
	if original.Status != "failed" && (original.Status != "succeeded" || original.Input.Command.Action != "refill") {
		return empty, fmt.Errorf("%w: supply cleanup requires fixed failed intent or unclaimed warm publication", errs.ErrConflict)
	}
	role := "clone"
	if original.Input.Command.Action == "template_build" {
		role = "cold"
	}
	childOp, _, err := machine.LoadChildOperationInTx(ctx, tx, original.OperationID, role)
	if err != nil {
		return empty, err
	}
	source, err := machine.LoadResourceStepInTx(ctx, tx, childOp.ID)
	if err != nil {
		return empty, err
	}
	if !operation.IsTerminal(source.Status) {
		return empty, fmt.Errorf("%w: supply resource outcome remains unresolved", errs.ErrConflict)
	}
	if err = machine.AllocationCleanupFence(ctx, tx, source.Candidate, nil); err != nil {
		return empty, err
	}
	if source.Input.SandboxID != original.Input.SandboxID || source.Input.TenantID != original.Input.Template.TenantID {
		return empty, fmt.Errorf("%w: supply source ownership changed", errs.ErrManualRecovery)
	}
	record, err := sc.ownership.ReadSandbox(ctx, tx, source.Input.SandboxID, source.Input.TenantID)
	if err != nil {
		return empty, err
	}
	settings, err := sc.ownership.SettingsCount(ctx, tx, record.ID)
	if err != nil {
		return empty, err
	}
	if settings != 0 || record.SlotAssignment != nil || record.SourceOperation != source.OperationID || record.VMID != source.Candidate {
		return empty, fmt.Errorf("%w: raw cleanup cannot bypass sandbox ownership", errs.ErrConflict)
	}
	input := SupplyCleanupInput{
		RequestTenantID: principal.TenantID,
		Request:         request,
		Original:        original,
		Source:          source,
	}
	if released, status, lookup := machine.LoadChildOperationInTx(ctx, tx, original.OperationID, "release"); lookup == nil && status == "succeeded" {
		receipt, err := machine.LoadResourceStepInTx(ctx, tx, released.ID)
		if err != nil {
			return empty, err
		}
		if receipt.Status != "succeeded" || receipt.State.Phase != "complete" || receipt.Input.SourceOperation != source.OperationID || receipt.Candidate != source.Candidate || record.State != "terminated" {
			return empty, fmt.Errorf("%w: supply original retirement receipt changed", errs.ErrManualRecovery)
		}
		input.Retired = &ownership.GenerationRef{
			OperationID: receipt.OperationID,
			InputHash:   receipt.Hash,
		}
	} else if lookup != nil && !errors.Is(lookup, sql.ErrNoRows) {
		return empty, lookup
	}
	if input.Retired == nil {
		if record.State != "provisioning" {
			return empty, fmt.Errorf("%w: supply current allocation changed", errs.ErrConflict)
		}
		currentMachine, instance, owner, err := machine.LoadVMInTx(ctx, tx, source)
		if err != nil {
			return empty, err
		}
		if currentMachine.Deleting || (source.Status == "succeeded" && (owner != "" || instance != source.State.Witness || !currentMachine.Verified || !currentMachine.AgentReady)) || (source.Status == "failed" && owner != source.OperationID) {
			return empty, fmt.Errorf("%w: supply current resource ownership changed", errs.ErrConflict)
		}
		if source.Status == "succeeded" {
			refs, err := machine.FailedCaptureReferencesInTx(ctx, tx, source)
			if err != nil {
				return empty, err
			}
			input.CaptureFailures = refs
		}
	}
	if original.Input.Command.Action == "refill" {
		reservation, status, err := LoadPoolReservation(ctx, tx, original.OperationID)
		if err != nil {
			return empty, err
		}
		if reservation.Source.OperationID != source.OperationID || reservation.Source.InputHash != source.Hash || (status != "ready" && status != "cleanup") {
			return empty, fmt.Errorf("%w: supply pool responsibility was selected or changed", errs.ErrConflict)
		}
		if status == "ready" {
			if _, _, err = VerifyReadyWarm(ctx, sc.proofs, tx, original.OperationID); err != nil {
				return empty, err
			}
			if err = quota.RemoveResourceReference(ctx, tx, quota.ResourceReference{
				Kind:       "vm",
				ID:         reservation.VMID,
				HolderKind: "warm",
				HolderID:   original.OperationID,
			}); err != nil {
				return empty, err
			}
			if err = store.RequireOne(dbgen.New(tx).MarkReadyCleanup(ctx, dbgen.MarkReadyCleanupParams{
				OperationID:     original.OperationID,
				Instance:        reservation.Instance,
				SourceInputHash: reservation.Source.InputHash,
			})); err != nil {
				return empty, err
			}
		}
		input.Pool = &reservation
	}
	accepted := operation.State{
		ID:     operation.NewID("op-"),
		Key:    key,
		Status: "pending",
		Result: operation.Result{
			SandboxID: record.ID,
			VMID:      source.Candidate,
		},
	}
	payload := operation.Encode(input)
	operations := operation.NewInTx(tx)
	if err = operations.RecordAdmission(ctx, operation.Admission{
		ID:        accepted.ID,
		ScopeKind: "node",
		ScopeID:   sc.nodeID,
		Key:       key,
		Request:   frozen,
		Status:    "pending",
		Result:    accepted.Result,
	}); err != nil {
		return empty, err
	}
	if err = operation.InsertPhaseStep(ctx, tx, operation.PhaseIntent{
		OperationID:         accepted.ID,
		StepKey:             "supply_cleanup",
		Action:              "supply_cleanup",
		Input:               payload,
		CandidateResourceID: source.Candidate,
		ExpectedInstance:    source.Input.Resource.Instance,
		Status:              "pending",
		Phase:               "admitted",
	}); err != nil {
		return empty, err
	}
	if err = store.RequireOne(dbgen.New(tx).InsertCleanupIntent(ctx, dbgen.InsertCleanupIntentParams{
		ID:           "supply_cleanup:" + accepted.ID,
		OperationID:  accepted.ID,
		ResourceKind: "supply_cleanup",
		ResourceID:   source.Candidate,
		StepKey:      "supply_cleanup",
		WitnessHash:  operation.Digest(payload),
	})); err != nil {
		return empty, err
	}
	if err = quota.AddResourceReference(ctx, tx, quota.ResourceReference{
		Kind:       "image",
		ID:         source.Input.Resource.Config.Image,
		HolderKind: "step",
		HolderID:   accepted.ID + ":supply_cleanup",
	}); err != nil {
		return empty, err
	}
	if err = sc.fault("supply_cleanup_admission_before_commit"); err != nil {
		return empty, err
	}
	if err = tx.Commit(); err != nil {
		return empty, err
	}
	if err = sc.store.Checkpoint(); err != nil {
		return accepted, err
	}
	if err = sc.fault("supply_cleanup_admitted"); err != nil {
		return accepted, err
	}
	sc.dispatch(accepted.ID)
	return accepted, nil
}

func (sc *SupplyCleanup) completeChildOperation(parent, role string, childOp machine.ChildOperation) error {
	sc.storeWriteMu.Lock()
	defer sc.storeWriteMu.Unlock()
	tx, err := sc.store.Database.BeginTx(sc.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	changed, err := childOp.Complete(sc.ctx, tx, parent, role)
	if err != nil || !changed {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return sc.store.Checkpoint()
}

func (sc *SupplyCleanup) resumeChild(childOp machine.ChildOperation) error {
	var handled bool
	var err error
	switch childOp.Kind {
	case "stop":
		handled, err = sc.stops.Resume(childOp.ID)
	case "capture_discard":
		handled, err = sc.captures.Resume(childOp.ID)
	case "release":
		handled, err = sc.vmReclamation.ResumeRelease(childOp.ID)
	case "discard":
		handled, err = sc.vmReclamation.ResumeDiscard(childOp.ID)
	default:
		return fmt.Errorf("supply cleanup child kind unsupported")
	}
	if err != nil {
		return err
	}
	if !handled {
		return fmt.Errorf("supply cleanup child lacks matching immutable step")
	}
	return nil
}

func (sc *SupplyCleanup) runChildOperation(parent, role string) (machine.ChildOperation, error) {
	childOp, status, err := machine.LoadChildOperation(sc.ctx, sc.store.Database, parent, role)
	if err != nil {
		return childOp, err
	}
	if status == "failed" {
		return childOp, fmt.Errorf("%w: retained lifecycle resource failed", errs.ErrConflict)
	}
	if status == "succeeded" {
		return childOp, nil
	}
	runErr := sc.resumeChild(childOp)
	if errors.Is(runErr, errs.ErrInterrupted) {
		return childOp, runErr
	}
	if err = sc.completeChildOperation(parent, role, childOp); err != nil {
		return childOp, errors.Join(err, runErr)
	}
	_, status, err = machine.LoadChildOperation(sc.ctx, sc.store.Database, parent, role)
	if err != nil {
		return childOp, err
	}
	if status != "succeeded" {
		return childOp, fmt.Errorf("%w: retained lifecycle resource failed", errs.ErrConflict)
	}
	return childOp, nil
}

// CleanupOwnershipReader checks that a retained raw allocation has not acquired
// sandbox settings. Both reads use the caller's original transaction.
type CleanupOwnershipReader interface {
	machine.SandboxOwnershipReader
	// SettingsCount counts persisted settings for the sandbox during cleanup verification.
	SettingsCount(ctx context.Context, db store.DBTX, sandboxID string) (int64, error)
}

func (sc *SupplyCleanup) runSupplyCleanup(step SupplyCleanupStep) error {
	if operation.IsTerminal(step.Status) {
		return nil
	}
	if step.Input.Retired == nil {
		source := step.Input.Source
		if len(step.Input.CaptureFailures) > 0 {
			if _, _, lookup := machine.LoadChildOperation(sc.ctx, sc.store.Database, step.OperationID, "stop"); errors.Is(lookup, sql.ErrNoRows) {
				parent := &SupplyCleanupAdmission{
					Parent: step,
					Role:   "stop",
				}
				if _, err := sc.stops.AdmitForParent(sc.ctx, machine.StopRequest{
					TenantID:         source.Input.TenantID,
					Key:              step.OperationID + ":stop",
					SandboxID:        source.Input.SandboxID,
					ExpectedInstance: source.State.Witness,
				}, parent); err != nil {
					return err
				}
			} else if lookup != nil {
				return lookup
			}
			stopped, err := sc.runChildOperation(step.OperationID, "stop")
			if err != nil {
				return err
			}
			for _, reference := range step.Input.CaptureFailures {
				role := "capture:" + reference.OperationID
				if _, _, lookup := machine.LoadChildOperation(sc.ctx, sc.store.Database, step.OperationID, role); errors.Is(lookup, sql.ErrNoRows) {
					parent := &SupplyCleanupAdmission{
						Parent: step,
						Role:   role,
					}
					if _, err = sc.captures.AdmitForParent(sc.ctx, machine.CaptureDiscardRequest{
						TenantID:          source.Input.TenantID,
						Key:               step.OperationID + ":" + role,
						SandboxID:         source.Input.SandboxID,
						FailedOperationID: reference.OperationID,
						ExpectedInstance:  source.State.Witness,
						StopOperationID:   stopped.ID,
					}, parent); err != nil {
						return err
					}
				} else if lookup != nil {
					return lookup
				}
				if _, err = sc.runChildOperation(step.OperationID, role); err != nil {
					return err
				}
			}
		}
		if _, _, lookup := machine.LoadChildOperation(sc.ctx, sc.store.Database, step.OperationID, "resource"); errors.Is(lookup, sql.ErrNoRows) {
			parent := &SupplyCleanupAdmission{
				Parent: step,
				Role:   "resource",
			}
			if source.Status == "failed" {
				if _, err := sc.vmReclamation.AdmitDiscardForParent(sc.ctx, machine.DiscardRequest{
					TenantID:          source.Input.TenantID,
					Key:               step.OperationID + ":resource",
					SandboxID:         source.Input.SandboxID,
					FailedOperationID: source.OperationID,
					ExpectedInstance:  source.Input.Resource.Instance,
				}, parent); err != nil {
					return err
				}
			} else {
				if _, err := sc.vmReclamation.AdmitReleaseForParent(sc.ctx, machine.ReleaseRequest{
					TenantID:  source.Input.TenantID,
					Key:       step.OperationID + ":resource",
					SandboxID: source.Input.SandboxID,
				}, parent); err != nil {
					return err
				}
			}
		} else if lookup != nil {
			return lookup
		}
		if _, err := sc.runChildOperation(step.OperationID, "resource"); err != nil {
			return err
		}
	}
	return sc.completeSupplyCleanup(step)
}

func (sc *SupplyCleanup) completeSupplyCleanup(step SupplyCleanupStep) error {
	sc.storeWriteMu.Lock()
	defer sc.storeWriteMu.Unlock()
	tx, err := sc.store.Database.BeginTx(sc.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	current, err := LoadSupplyCleanup(sc.ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, step) {
		return fmt.Errorf("supply cleanup current intent changed")
	}
	original, err := LoadSupply(sc.ctx, tx, step.Input.Original.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(original, step.Input.Original) {
		return fmt.Errorf("supply cleanup original terminal changed")
	}
	source := step.Input.Source
	if step.Input.Retired != nil {
		retired, err := machine.LoadResourceStepInTx(sc.ctx, tx, step.Input.Retired.OperationID)
		if err != nil {
			return err
		}
		if retired.Hash != step.Input.Retired.InputHash || retired.Status != "succeeded" || retired.State.Phase != "complete" || retired.Input.SourceOperation != source.OperationID {
			return fmt.Errorf("supply cleanup original retirement proof changed")
		}
	} else {
		childOp, status, err := machine.LoadChildOperationInTx(sc.ctx, tx, step.OperationID, "resource")
		if err != nil {
			return err
		}
		if status != "succeeded" {
			return errs.ErrInterrupted
		}
		switch childOp.Kind {
		case "release":
			retired, err := machine.LoadResourceStepInTx(sc.ctx, tx, childOp.ID)
			if err != nil {
				return err
			}
			if retired.Status != "succeeded" || retired.State.Phase != "complete" || retired.Input.SourceOperation != source.OperationID || retired.Candidate != source.Candidate {
				return fmt.Errorf("supply cleanup release receipt changed")
			}
		case "discard":
			retired, err := machine.LoadDiscard(sc.ctx, tx, childOp.ID)
			if err != nil {
				return err
			}
			if retired.Status != "succeeded" || retired.State.Phase != "complete" || !reflect.DeepEqual(retired.Input.Source, source) {
				return fmt.Errorf("supply cleanup failed-candidate receipt changed")
			}
		default:
			return fmt.Errorf("supply cleanup resource link kind unsupported")
		}
	}
	count, err := machine.CurrentVMCount(sc.ctx, tx, source.Candidate)
	if err != nil || count != 0 {
		return fmt.Errorf("supply cleanup VM responsibility remains: %v", err)
	}
	if step.Input.Pool != nil {
		reservation, status, err := LoadPoolReservation(sc.ctx, tx, original.OperationID)
		if err != nil {
			return err
		}
		if status != "cleanup" || !reflect.DeepEqual(reservation, *step.Input.Pool) {
			return fmt.Errorf("supply cleanup pool slot changed")
		}
		if err = store.RequireOne(dbgen.New(tx).DeleteReservation(sc.ctx, dbgen.DeleteReservationParams{
			OperationID:     original.OperationID,
			Status:          "cleanup",
			Instance:        reservation.Instance,
			SourceInputHash: reservation.Source.InputHash,
		})); err != nil {
			return err
		}
	}
	if original.Status == "failed" {
		if err = quota.RemoveResourceReference(sc.ctx, tx, quota.ResourceReference{
			Kind:       "image",
			ID:         source.Input.Resource.Config.Image,
			HolderKind: "step",
			HolderID:   original.OperationID + ":supply",
		}); err != nil {
			return err
		}
		if err = store.RequireOne(dbgen.New(tx).CompletePendingCleanupKind(sc.ctx, dbgen.CompletePendingCleanupKindParams{
			ID:           "supply:" + original.OperationID,
			OperationID:  original.OperationID,
			ResourceKind: "supply",
		})); err != nil {
			return err
		}
	}
	if err = quota.RemoveResourceReference(sc.ctx, tx, quota.ResourceReference{
		Kind:       "image",
		ID:         source.Input.Resource.Config.Image,
		HolderKind: "step",
		HolderID:   step.OperationID + ":supply_cleanup",
	}); err != nil {
		return err
	}
	operations := operation.NewInTx(tx)
	if err = store.RequireOne(dbgen.New(tx).CompletePendingCleanupKind(sc.ctx, dbgen.CompletePendingCleanupKindParams{
		ID:           "supply_cleanup:" + step.OperationID,
		OperationID:  step.OperationID,
		ResourceKind: "supply_cleanup",
	})); err != nil {
		return err
	}
	if err = operation.AdvancePhase(sc.ctx, tx, operation.PhaseChange{
		OperationID:    step.OperationID,
		StepKey:        "supply_cleanup",
		InputHash:      step.Hash,
		PreviousStatus: step.Status,
		PreviousPhase:  step.Phase,
		NextStatus:     "succeeded",
		NextPhase:      "complete",
	}); err != nil {
		return err
	}
	if err = operations.MarkSucceeded(sc.ctx, step.OperationID); err != nil {
		return err
	}
	if err = sc.fault("supply_cleanup_completion_before_commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return sc.store.Checkpoint()
}
