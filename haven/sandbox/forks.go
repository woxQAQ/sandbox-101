package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/credentials"
	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

type ForkBackend interface {
	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loomtypes.Config) error
}

type ForkOptions struct {
	Backend  ForkBackend
	Guest    ActivationGuest
	Capacity ProvisionCapacity
	Fault    func(string) error
}

type ForkDependencies struct {
	StoreWriteMu           *sync.Mutex
	TenantIdempotencyLocks *operation.IdempotencyLocks
	AdmissionGate          execution.AdmissionGate
	Workers                *execution.Workers
	Registry               *ephemeral.Registry
	Proofs                 machine.SnapshotProofs
	Finalizer              *operation.Finalizer
	CommandIdentity        *operation.RetryIdentity
	AdmissionPolicy        *AdmissionPolicy
	Availability           *atomic.Bool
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
	storeWriteMu           *sync.Mutex
	admissionGate          execution.AdmissionGate
	tenantIdempotencyLocks *operation.IdempotencyLocks
	forkBatchLocks         execution.KeyedLocks[string]
	workers                *execution.Workers
	registry               *ephemeral.Registry
	proofs                 machine.SnapshotProofs
	catalog                *Catalog
	identity               *operation.RetryIdentity
	admissionPolicy        *AdmissionPolicy
	availability           *atomic.Bool
	operationMonitor       *operation.Monitor
	provisioning           *Provisioner
	captures               *machine.Captures
	vmReclamation          *machine.VMReclamation
	lifecycle              *Lifecycle
	directPolicies         *machine.DirectPolicies
	childOperations        *machine.ChildOperations
	opts                   ForkOptions
	finalizer              *operation.Finalizer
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
		finalizer:              dependencies.Finalizer,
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

func (f *Forks) dispatchBranch(branch ForkBranch) bool {
	if f.store.ManualRecovery {
		return false
	}
	id := branch.Child.ID
	return f.workers.Start(id, func() error {
		handled, err := f.directPolicies.ResumePendingRetirement(f.ctx, id)
		if err != nil {
			return err
		}
		if handled {
			return errs.ErrInterrupted
		}
		return f.provisioning.resumeForkBranch(branch)
	})
}

// Resume claims the route once the fork root is found, including when its proof is incomplete.
func (f *Forks) Resume(id string) (bool, error) {
	if f.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume fork", errs.ErrManualRecovery)
	}
	group, err := LoadFork(f.ctx, f.store.Database, id)
	if err != nil {
		if group.OperationID == "" && errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return group.OperationID != "", err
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

func (f *Forks) resumeChild(childOp machine.ChildOperation) error {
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
		return fmt.Errorf("%w: fork resource step missing", errs.ErrManualRecovery)
	}
	return err
}

// A fork group owns the whole requested batch before any capture or allocation.
// Source contains either a completed snapshot or the exact generation to capture.
type ForkInput struct {
	RequestTenantID string                    `json:"request_tenant_id"`
	OwnerTenantID   string                    `json:"owner_tenant_id"`
	CallerRole      string                    `json:"caller_role,omitempty"`
	Command         operation.Intent          `json:"command"`
	Spec            supply.ProvisionSpec      `json:"spec"`
	Settings        Settings                  `json:"settings"`
	Targets         []ownership.SandboxRecord `json:"targets"`
	SourceSandbox   *ownership.SandboxRecord  `json:"source_sandbox,omitempty"`
	Source          *machine.ResourceStep     `json:"source,omitempty"`
	Snapshot        *machine.SnapshotSource   `json:"snapshot,omitempty"`
	Checkpoint      *Checkpoint               `json:"checkpoint,omitempty"`
}

type ForkState struct {
	Phase    string                  `json:"phase"`
	Snapshot *machine.SnapshotSource `json:"snapshot,omitempty"`
	Batch    *ForkBatch              `json:"-"`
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
	var step ForkStep
	record, err := dbgen.New(query).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "fork_group",
	})
	if err != nil {
		return step, err
	}
	step.OperationID = id
	payload := record.Input
	action, candidate, expected := record.Action, record.CandidateResourceID, record.ExpectedInstance
	step.Hash, step.Status = record.InputHash, record.Status
	if operation.Digest(payload) != step.Hash {
		return step, fmt.Errorf("%w: fork group input changed", errs.ErrManualRecovery)
	}
	if err = json.Unmarshal(payload, &step.Input); err != nil {
		return step, fmt.Errorf("%w: invalid fork input: %w", errs.ErrManualRecovery, err)
	}
	doc, present, err := store.UnmarshalDoc[forkProgressDoc](record.Progress)
	if err != nil || !present {
		return step, fmt.Errorf("%w: cannot read fork progress for %s: %v", errs.ErrManualRecovery, id, err)
	}
	// The retired fork_progress table bounded child_count at 0..32; keep that
	// contract at the loader so corrupt progress fails before any dispatch.
	if doc.ChildCount < 0 || doc.ChildCount > 32 {
		return step, fmt.Errorf("%w: fork child count out of bounds", errs.ErrManualRecovery)
	}
	step.State = ForkState{
		Phase: record.Phase.String,
		Error: doc.Error,
	}
	if action != "fork" || candidate != id || expected != "" || step.Input.Command.Action != "fork" || len(step.Input.Targets) < 1 || len(step.Input.Targets) > 32 || len(step.Input.Targets) != step.Input.Command.Count || (step.Input.Source == nil) == (step.Input.Snapshot == nil) {
		return step, fmt.Errorf("%w: fork group source or batch identity changed", errs.ErrManualRecovery)
	}
	ids := map[string]bool{}
	for _, target := range step.Input.Targets {
		if target.ID == "" || target.TenantID != step.Input.OwnerTenantID || target.OperationID != id || target.State != "provisioning" || target.VMID != "" || target.SourceOperation != "" || target.Birth.Image != step.Input.Spec.Image || target.Birth.Shape != step.Input.Spec.Shape || target.Birth.Epoch == "" || ids[target.ID] {
			return step, fmt.Errorf("%w: fork placement identity changed", errs.ErrManualRecovery)
		}
		ids[target.ID] = true
	}
	if err := step.validateProgress(doc.ChildCount); err != nil {
		return step, err
	}
	parent, err := operation.NewInTx(query).LoadProjectionSource(ctx, id)
	if err != nil {
		return step, forkDependencyError("operation", err)
	}
	if err := step.verifyAdmission(parent); err != nil {
		return step, err
	}
	links, err := dbgen.New(query).CountForkBranchLinks(ctx, id)
	if err != nil {
		return step, err
	}
	if links != int64(doc.ChildCount) {
		return step, fmt.Errorf("%w: fork branch links differ from the committed count", errs.ErrManualRecovery)
	}
	step.State.Snapshot, err = forkSnapshotInTx(ctx, query, step, doc)
	if err == nil && doc.ChildCount > 0 {
		step.State.Batch, err = loadForkBatch(ctx, query, step)
	}
	return step, err
}

// A missing dependency of an existing fork is a broken proof on this route.
func forkDependencyError(role string, err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: fork %s missing", errs.ErrManualRecovery, role)
	}
	return fmt.Errorf("reading fork %s: %w", role, err)
}

// forkSnapshotInTx checks historical capture evidence without consulting current
// VM ownership or requiring a snapshot to remain in the live catalog.
func forkSnapshotInTx(ctx context.Context, tx *sql.Tx, step ForkStep, doc forkProgressDoc) (*machine.SnapshotSource, error) {
	if frozen := step.Input.Snapshot; frozen != nil {
		if doc.CaptureOperationID != "" || doc.PublicationHash != "" || step.State.Phase == "admitted" {
			return nil, fmt.Errorf("%w: snapshot fork has conflicting capture progress", errs.ErrManualRecovery)
		}
		capture, err := machine.LoadCaptureInTx(ctx, tx, frozen.CaptureOperation)
		if err != nil {
			return nil, forkDependencyError("snapshot capture", err)
		}
		publication, err := capture.Publication(step.Input.OwnerTenantID)
		if err != nil {
			return nil, err
		}
		if !reflect.DeepEqual(publication, *frozen) {
			return nil, fmt.Errorf("%w: fork snapshot differs from the frozen publication", errs.ErrManualRecovery)
		}
		return frozen, nil
	}

	child, linkStatus, err := machine.LoadChildOperationInTx(ctx, tx, step.OperationID, "capture")
	if err != nil {
		return nil, forkDependencyError("capture link", err)
	}
	capture, err := machine.LoadCaptureInTx(ctx, tx, child.ID)
	if err != nil {
		return nil, forkDependencyError("capture step", err)
	}
	source := step.Input.Source
	link, err := dbgen.New(tx).GetStep(ctx, dbgen.GetStepParams{OperationID: step.OperationID, StepKey: "link:capture"})
	if err != nil {
		return nil, forkDependencyError("capture link", err)
	}
	if source.State.Witness == "" || link.ExpectedInstance != source.State.Witness {
		return nil, fmt.Errorf("%w: fork capture link lacks its original instance", errs.ErrManualRecovery)
	}
	request := machine.CaptureRequest{
		TenantID:         step.Input.OwnerTenantID,
		SandboxID:        step.Input.Command.SandboxID,
		Key:              step.OperationID + ":capture",
		ExpectedInstance: source.State.Witness,
	}
	if child.Kind != "capture" || child.Candidate != capture.Input.Snapshot.ID || capture.Input.Request != request || !reflect.DeepEqual(capture.Input.Source, *source) || !reflect.DeepEqual(&capture.Input.Sandbox, step.Input.SourceSandbox) {
		return nil, fmt.Errorf("%w: fork capture differs from the admitted source", errs.ErrManualRecovery)
	}
	if operation.IsTerminal(linkStatus) && linkStatus != capture.Status {
		return nil, fmt.Errorf("%w: fork capture link and step disagree", errs.ErrManualRecovery)
	}
	beforeHandoff := step.State.Phase == "admitted"
	hasAnchor := doc.CaptureOperationID != "" || doc.PublicationHash != ""
	if beforeHandoff && hasAnchor {
		return nil, fmt.Errorf("%w: admitted fork already records a publication", errs.ErrManualRecovery)
	}
	if capture.Status != "succeeded" {
		if beforeHandoff {
			return nil, nil
		}
		if hasAnchor || linkStatus != "failed" || doc.ChildCount != 0 || (step.State.Phase != "compensating" && step.State.Phase != "failed") {
			return nil, fmt.Errorf("%w: fork lacks its completed capture publication", errs.ErrManualRecovery)
		}
		childState, err := operation.NewInTx(tx).GetScopedState(ctx, "tenant", request.TenantID, child.ID)
		if err != nil {
			return nil, err
		}
		if childState.Status != "failed" || childState.Result.SnapshotID != child.Candidate || capture.State.Error == "" || capture.State.ResumeRequired {
			return nil, fmt.Errorf("%w: fork capture lacks its original failure", errs.ErrManualRecovery)
		}
		return nil, nil
	}
	publication, err := capture.Publication(step.Input.OwnerTenantID)
	if err != nil {
		return nil, err
	}
	if beforeHandoff {
		return nil, nil // Successful capture still awaits the parent's pin transaction.
	}
	if linkStatus != "succeeded" || doc.CaptureOperationID != child.ID || doc.PublicationHash != operation.Digest(operation.Encode(publication)) {
		return nil, fmt.Errorf("%w: fork progress differs from its completed capture publication", errs.ErrManualRecovery)
	}
	return &publication, nil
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
	Target ownership.SandboxRecord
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
	// allocateFork verified the captured group before funding any branch in
	// this transaction. Earlier targets now have uncommitted links.
	group := admission.Group
	if group.State.Phase != "captured" || group.State.Snapshot == nil || !reflect.DeepEqual(*group.State.Snapshot, source) || !reflect.DeepEqual(admission.Target, target) || holder != forkSlotHolder(group.OperationID, target.ID) {
		return nil, fmt.Errorf("%w: fork placement no longer owns its prefunded slot", errs.ErrConflict)
	}
	settings, err := loadSettingsInTx(ctx, tx, target.ID)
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
	return writeForkTransition(ctx, tx, step, next, status, next.Batch.count())
}

// The allocation transaction supplies its completed branch count before loading
// the committed representation. Its captured predecessor was verified before the first insert.
func writeForkTransition(ctx context.Context, tx *sql.Tx, step ForkStep, next ForkState, status string, childCount int) error {
	doc := forkProgressDoc{
		ChildCount: childCount,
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
	// The new compensation phase must already have its failed capture receipt
	// or its original publication and branch links before the decision commits.
	if _, err = LoadForkInTx(f.ctx, tx, step.OperationID); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	step.State, step.Status = state, "running"
	return nil
}

func (f *Forks) forkSecrets(group ForkStep) {
	f.registry.CopyOperationSecrets(group.OperationID, group.State.Batch.operationIDs()...)
}

func sameForkTargets(first, second []string) bool {
	return slices.Equal(first, second)
}
