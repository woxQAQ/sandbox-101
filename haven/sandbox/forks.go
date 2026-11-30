package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/credentials"
	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

type ForkBackend interface {
	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loom.Config) error
}

type ForkOptions struct {
	Backend  ForkBackend
	Guest    ActivationGuest
	Capacity ProvisionCapacity
	Fault    func(string) error
}

type ForkDependencies struct {
	StoreWriteMu           execution.Guard
	TenantIdempotencyLocks *operation.IdempotencyLocks
	AdmissionGate          execution.AdmissionGate
	Workers                *execution.Workers
	Registry               *ephemeral.Registry
	Proofs                 machine.SnapshotProofs
	Committer              *operation.Committer
	CommandIdentity        *operation.RetryIdentity
	AdmissionPolicy        *AdmissionPolicy
	Availability           *execution.Availability
	OperationMonitor       *operation.Monitor
	Provisioning           *Provisioner
	Captures               *machine.Captures
	VMReclamation          *machine.VMReclamation
	Lifecycle              *Lifecycle
	DirectPolicies         *machine.DirectPolicies
	ChildOperations        *machine.ChildOperations
}

// Forks owns batch placement and compensation. Every target and reservation is
// committed together before branch effects; child publications remain immutable.
type Forks struct {
	store                  store.Handle
	ctx                    context.Context
	storeWriteMu           execution.Guard
	admissionGate          execution.AdmissionGate
	tenantIdempotencyLocks *operation.IdempotencyLocks
	forkBatchLocks         execution.KeyedLocks[string]
	workers                *execution.Workers
	registry               *ephemeral.Registry
	proofs                 machine.SnapshotProofs
	catalog                *Catalog
	identity               *operation.RetryIdentity
	admissionPolicy        *AdmissionPolicy
	availability           *execution.Availability
	operationMonitor       *operation.Monitor
	provisioning           *Provisioner
	captures               *machine.Captures
	vmReclamation          *machine.VMReclamation
	lifecycle              *Lifecycle
	directPolicies         *machine.DirectPolicies
	childOperations        *machine.ChildOperations
	opts                   ForkOptions
	committer              *operation.Committer
}

func NewForks(state *store.State, dependencies ForkDependencies, options ForkOptions) *Forks {
	return &Forks{
		store:                  state.Handle(),
		ctx:                    dependencies.Workers.Context(),
		storeWriteMu:           dependencies.StoreWriteMu,
		admissionGate:          dependencies.AdmissionGate,
		tenantIdempotencyLocks: dependencies.TenantIdempotencyLocks,
		workers:                dependencies.Workers,
		registry:               dependencies.Registry,
		proofs:                 dependencies.Proofs,
		catalog:                NewCatalog(state.Database()),
		identity:               dependencies.CommandIdentity,
		admissionPolicy:        dependencies.AdmissionPolicy,
		availability:           dependencies.Availability,
		operationMonitor:       dependencies.OperationMonitor,
		provisioning:           dependencies.Provisioning,
		captures:               dependencies.Captures,
		vmReclamation:          dependencies.VMReclamation,
		lifecycle:              dependencies.Lifecycle,
		directPolicies:         dependencies.DirectPolicies,
		childOperations:        dependencies.ChildOperations,
		opts:                   options,
		committer:              dependencies.Committer,
	}
}

func (f *Forks) fault(point string) error {
	if f.opts.Fault != nil {
		return f.opts.Fault(point)
	}
	return nil
}

// resumeIfAccepted returns the operation matching the retry and schedules
// unfinished work for resumption when automatic recovery is enabled.
func (f *Forks) resumeIfAccepted(ctx context.Context, principal authorization.Principal, key string, command operation.Intent) (operation.State, bool, error) {
	accepted, found, err := f.identity.Existing(ctx, principal, key, command)
	if found && err == nil && !operation.IsTerminal(accepted.Status) {
		f.dispatch(accepted.ID)
	}
	return accepted, found, err
}

func (f *Forks) dispatch(id string) {
	if f.store.ManualRecovery {
		return
	}
	f.workers.Start(id, func() error {
		if handled, err := f.directPolicies.ResumePendingRetirement(f.ctx, id); handled || err != nil {
			return err
		}
		_, err := f.Resume(id)
		return err
	})
}

func (f *Forks) dispatchBranch(id string) {
	if f.store.ManualRecovery {
		return
	}
	f.workers.Start(id, func() error {
		if handled, err := f.directPolicies.ResumePendingRetirement(f.ctx, id); handled || err != nil {
			return err
		}
		return f.provisioning.Resume(id)
	})
}

func (f *Forks) Resume(id string) (bool, error) {
	if f.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume fork", errs.ErrManualRecovery)
	}
	group, err := LoadFork(f.ctx, f.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	unlock := f.forkBatchLocks.Lock(id)
	defer unlock()
	group, err = LoadFork(f.ctx, f.store.Database, id)
	if err != nil {
		return true, err
	}
	if operation.IsTerminal(group.Status) {
		return true, nil
	}
	return true, f.runForkGroup(group)
}

func (f *Forks) runChildOperation(parent, role string) (machine.ChildOperation, error) {
	return f.childOperations.Run(parent, role, func(childOp machine.ChildOperation) error {
		if handled, err := f.directPolicies.ResumePendingRetirement(f.ctx, childOp.ID); handled || err != nil {
			return err
		}
		var handled bool
		var err error
		switch childOp.Kind {
		case "capture":
			handled, err = f.captures.Resume(childOp.ID)
		case "discard":
			handled, err = f.vmReclamation.ResumeDiscard(childOp.ID)
		case "lifecycle":
			handled, err = f.lifecycle.Resume(childOp.ID)
		default:
			return fmt.Errorf("unsupported fork resource kind %q", childOp.Kind)
		}
		if !handled && err == nil {
			return fmt.Errorf("fork resource step missing")
		}
		return err
	})
}

// A fork group owns the whole requested batch before any capture or allocation.
// Source contains either a completed snapshot or the exact generation to capture.
type ForkInput struct {
	RequestTenantID string                  `json:"request_tenant_id"`
	OwnerTenantID   string                  `json:"owner_tenant_id"`
	CallerRole      string                  `json:"caller_role,omitempty"`
	Command         operation.Intent        `json:"command"`
	Spec            supply.ProvisionSpec    `json:"spec"`
	Settings        Settings                `json:"settings"`
	Targets         []ownership.Sandbox     `json:"targets"`
	SourceSandbox   *ownership.Sandbox      `json:"source_sandbox,omitempty"`
	Source          *machine.ResourceStep   `json:"source,omitempty"`
	Snapshot        *machine.SnapshotSource `json:"snapshot,omitempty"`
	Checkpoint      *Checkpoint             `json:"checkpoint,omitempty"`
}

type ForkState struct {
	Phase    string                  `json:"phase"`
	Snapshot *machine.SnapshotSource `json:"snapshot,omitempty"`
	Children []string                `json:"children,omitempty"`
	Error    string                  `json:"error,omitempty"`
}

type ForkStep struct {
	OperationID string
	Hash        string
	Status      string
	Input       ForkInput
	State       ForkState
}

func LoadFork(ctx context.Context, query store.TransactionalDB, id string) (ForkStep, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (ForkStep, error) {
		return LoadForkInTx(ctx, tx, id)
	})
}

func LoadForkInTx(ctx context.Context, query *sql.Tx, id string) (ForkStep, error) {
	step := ForkStep{
		OperationID: id,
	}
	record, err := dbgen.New(query).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "fork_group",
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
	if operation.Digest(payload) != step.Hash {
		return step, fmt.Errorf("fork group input changed")
	}
	if err = json.Unmarshal(payload, &step.Input); err != nil {
		return step, err
	}
	doc, present, err := store.UnmarshalDoc[forkProgressDoc](record.Progress)
	if err != nil || !present {
		return step, fmt.Errorf("cannot read fork progress for %s: %v", id, err)
	}
	// The retired fork_progress table bounded child_count at 0..32; keep that
	// contract at the loader so corrupt progress fails before any dispatch.
	if doc.ChildCount < 0 || doc.ChildCount > 32 {
		return step, fmt.Errorf("%w: fork child count out of bounds", errs.ErrManualRecovery)
	}
	step.State = ForkState{
		Phase:    record.Phase.String,
		Error:    doc.Error,
		Snapshot: step.Input.Snapshot,
	}
	if doc.CaptureOperationID != "" {
		if step.Input.Snapshot != nil {
			return step, fmt.Errorf("fork has conflicting snapshot sources")
		}
		source, err := machine.CapturePublication(ctx, query, doc.CaptureOperationID)
		if err != nil {
			return step, err
		}
		if operation.Digest(operation.Encode(source)) != doc.PublicationHash {
			return step, fmt.Errorf("fork original capture publication changed")
		}
		step.State.Snapshot = &source
	}
	for index := 0; index < doc.ChildCount; index++ {
		childOp, _, err := machine.LoadChildOperationInTx(ctx, query, id, fmt.Sprintf("branch:%d", index))
		if err != nil {
			return step, fmt.Errorf("cannot read fork %s branch %d: %v", id, index, err)
		}
		step.State.Children = append(step.State.Children, childOp.ID)
	}
	if action != "fork" || candidate != id || expected != "" || step.Input.Command.Action != "fork" || len(step.Input.Targets) < 1 || len(step.Input.Targets) > 32 || len(step.Input.Targets) != step.Input.Command.Count || (step.Input.Source == nil) == (step.Input.Snapshot == nil) {
		return step, fmt.Errorf("fork group source or batch identity changed")
	}
	ids := map[string]bool{}
	for _, target := range step.Input.Targets {
		if target.TenantID != step.Input.OwnerTenantID || target.OperationID != id || target.State != "provisioning" || target.VMID != "" || target.SourceOperation != "" || target.Identity.Image != step.Input.Spec.Image || target.Identity.Shape != step.Input.Spec.Shape || target.Identity.Epoch == "" || ids[target.ID] {
			return step, fmt.Errorf("fork placement identity changed")
		}
		ids[target.ID] = true
	}
	switch step.State.Phase {
	case "allocated", "compensating", "complete":
		// Past allocation every target owns one verified branch link; an empty
		// or short child list would index outside the target set at resume.
		if len(step.State.Children) != len(step.Input.Targets) {
			return step, fmt.Errorf("%w: fork allocation lacks verified branch links", errs.ErrManualRecovery)
		}
	}
	if len(step.State.Children) != 0 && len(step.State.Children) != len(step.Input.Targets) {
		return step, fmt.Errorf("fork child batch is incomplete")
	}
	switch step.State.Phase {
	case "admitted", "captured", "allocated", "compensating", "complete", "failed":
	default:
		return step, fmt.Errorf("fork group phase is unknown")
	}
	return step, nil
}

type forkAdmission struct {
	admissionGate execution.AdmissionGate
	proofs        machine.SnapshotProofs
	capacity      ProvisionCapacity
	credentials   *credentials.Store
	Parent        operation.State
	// Submitted is the caller's raw command before source-policy inheritance;
	// the frozen request document matches idempotent retries against it.
	Submitted  operation.Intent
	Input      ForkInput
	CallerRole string
	Free       int64
}

type forkBranchAdmission struct {
	Group  ForkStep
	Target ownership.Sandbox
	Index  int
}

func (admission *forkAdmission) AdmitResource(ctx context.Context, tx *sql.Tx, request machine.ResourceAdmission) error {
	child, kind, candidate := request.Child, request.Kind, request.Candidate
	if admission.Input.Source == nil || kind != "capture" {
		return fmt.Errorf("%w: fork capture dependency changed", errs.ErrConflict)
	}
	source, err := machine.LoadResourceStepInTx(ctx, tx, admission.Input.Source.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(source, *admission.Input.Source) || child.Result.VMID != source.Candidate || child.Result.SandboxID != source.Input.SandboxID || candidate != child.Result.SnapshotID {
		return fmt.Errorf("%w: fork capture original source changed", errs.ErrConflict)
	}
	admission.Parent.Result.SnapshotID = child.Result.SnapshotID
	if err = admission.admitIntent(ctx, tx); err != nil {
		return err
	}
	return machine.RegisterChildOperation(ctx, tx, machine.ChildOperationParent{
		OperationID:      admission.Parent.ID,
		Role:             "capture",
		ExpectedInstance: admission.Input.Source.State.Witness,
	}, request)
}

func (admission *forkBranchAdmission) ValidateProvisionTarget(ctx context.Context, tx *sql.Tx, claim ProvisionSlotClaim) (*machine.QuotaDestination, error) {
	target, source, holder := claim.Sandbox, claim.Source, claim.Holder
	group, err := LoadForkInTx(ctx, tx, admission.Group.OperationID)
	if err != nil {
		return nil, err
	}
	if group.Hash != admission.Group.Hash || operation.IsTerminal(group.Status) || group.State.Phase != "captured" || !reflect.DeepEqual(group.State.Snapshot, admission.Group.State.Snapshot) || group.State.Snapshot == nil || !reflect.DeepEqual(*group.State.Snapshot, source) || admission.Index < 0 || admission.Index >= len(group.Input.Targets) || !reflect.DeepEqual(group.Input.Targets[admission.Index], target) || holder != forkSlotHolder(group.OperationID, target.ID) {
		return nil, fmt.Errorf("%w: fork placement no longer owns its prefunded slot", errs.ErrConflict)
	}
	settings, err := LoadSettingsInTx(ctx, tx, target.ID)
	if err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(settings, group.Input.Settings) {
		return nil, fmt.Errorf("%w: fork placement settings changed", errs.ErrConflict)
	}
	return nil, nil
}

func (admission *forkBranchAdmission) AdmitResource(ctx context.Context, tx *sql.Tx, request machine.ResourceAdmission) error {
	if request.Kind != "clone" || request.Child.Result.SandboxID != admission.Target.ID {
		return fmt.Errorf("%w: fork branch resource identity changed", errs.ErrConflict)
	}
	if err := matchSettings(ctx, tx, admission.Target.ID, admission.Group.Input.Settings); err != nil {
		return err
	}
	if err := clearSettings(ctx, tx, admission.Target.ID, admission.Group.Input.Settings.Generation); err != nil {
		return err
	}
	return machine.RegisterChildOperation(ctx, tx, machine.ChildOperationParent{
		OperationID: admission.Group.OperationID,
		Role:        fmt.Sprintf("branch:%d", admission.Index),
	}, request)
}

func forkSlotHolder(group, sandbox string) string {
	return "fork:" + group + ":" + sandbox
}

func forkTargetIDs(input ForkInput) []string {
	ids := make([]string, len(input.Targets))
	for index, target := range input.Targets {
		ids[index] = target.ID
	}
	return ids
}

// forkProgressDoc persists the fork anchors: the source capture identity and
// the branch count. The snapshot and children are rebuilt from those anchors
// and reverified on every load.
type forkProgressDoc struct {
	CaptureOperationID string `json:"capture_operation_id,omitempty"`
	PublicationHash    string `json:"publication_hash,omitempty"`
	ChildCount         int    `json:"child_count"`
	Error              string `json:"error,omitempty"`
}

func transitionFork(ctx context.Context, tx *sql.Tx, step ForkStep, next ForkState, status string) error {
	current, err := LoadForkInTx(ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current.State, step.State) {
		return fmt.Errorf("fork progress changed")
	}
	doc := forkProgressDoc{
		ChildCount: len(next.Children),
		Error:      next.Error,
	}
	if next.Snapshot != nil && step.Input.Snapshot == nil {
		doc.CaptureOperationID = next.Snapshot.CaptureOperation
		doc.PublicationHash = operation.Digest(operation.Encode(next.Snapshot))
	}
	return store.RequireOne(dbgen.New(tx).TransitionFork(ctx, dbgen.TransitionForkParams{
		OperationID:    step.OperationID,
		InputHash:      step.Hash,
		PreviousStatus: step.Status,
		NextStatus:     status,
		Progress:       operation.Encode(doc),
		PreviousPhase: sql.NullString{
			String: step.State.Phase,
			Valid:  true,
		},
		NextPhase: sql.NullString{
			String: next.Phase,
			Valid:  true,
		},
	}))
}

func (f *Forks) saveFork(step *ForkStep, state ForkState) error {
	f.storeWriteMu.Lock()
	defer f.storeWriteMu.Unlock()
	tx, err := f.store.Database.BeginTx(f.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err = transitionFork(f.ctx, tx, *step, state, "running"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	step.State, step.Status = state, "running"
	return nil
}

func (f *Forks) forkSecrets(group ForkStep) {
	f.registry.CopyOperationSecrets(group.OperationID, group.State.Children...)
}

func sameForkTargets(first, second []string) bool {
	return slices.Equal(first, second)
}
