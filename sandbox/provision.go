package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

// ProvisionOptions freezes the runtime effects and node capacity at construction.
type ProvisionOptions struct {
	Backend  machine.ProvisionBackend
	Capacity ProvisionCapacity
	Fault    func(string) error
}

// ProvisionDependencies supplies the coordinator's shared execution owners and
// physical capabilities. Construction does not select workflow modes.
type ProvisionDependencies struct {
	VMGuards       machine.VMGuards
	Lifetime       *execution.Lifetime
	AdmissionGate  execution.AdmissionGate
	Workers        *execution.Workers
	Registry       *ephemeral.Registry
	Proofs         machine.ResourceProofs
	Activations    *Activations
	DirectPolicies *machine.DirectPolicies
	Finalizer      *operation.Finalizer
}

// Provisioner admits and executes cold/clone/restore intents using the shared
// admission gate and workers. It owns no independent shutdown or runner state.
type Provisioner struct {
	store          store.Handle
	ctx            context.Context
	lifetime       *execution.Lifetime
	storeWriteMu   *sync.Mutex
	admissionGate  execution.AdmissionGate
	workers        *execution.Workers
	registry       *ephemeral.Registry
	directPolicies *machine.DirectPolicies
	proofs         machine.ResourceProofs
	backend        machine.ProvisionBackend
	activations    *Activations
	capacity       ProvisionCapacity
	faultPoint     func(string) error
	finalizer      *operation.Finalizer
	provisioning   *machine.Provisioning
}

func NewProvisioner(state *store.State, dependencies ProvisionDependencies, options ProvisionOptions) *Provisioner {
	provisioning := machine.NewProvisioning(state, machine.ProvisioningDependencies{
		Context:      dependencies.Lifetime.Context(),
		VMGuards:     dependencies.VMGuards,
		Proofs:       dependencies.Proofs,
		Backend:      options.Backend,
		Collaborator: Collaborator(),
		Activate:     dependencies.Activations.activate,
		Finalizer:    dependencies.Finalizer,
	}, options.Fault)
	return &Provisioner{
		store:          state.Handle(),
		ctx:            dependencies.Lifetime.Context(),
		lifetime:       dependencies.Lifetime,
		storeWriteMu:   dependencies.VMGuards.StoreWriteMu,
		proofs:         dependencies.Proofs,
		admissionGate:  dependencies.AdmissionGate,
		workers:        dependencies.Workers,
		registry:       dependencies.Registry,
		directPolicies: dependencies.DirectPolicies,
		backend:        options.Backend,
		activations:    dependencies.Activations,
		provisioning:   provisioning,
		capacity:       options.Capacity,
		faultPoint:     options.Fault,
		finalizer:      dependencies.Finalizer,
	}
}

func (p *Provisioner) fault(point string) error {
	if p.faultPoint != nil {
		return p.faultPoint(point)
	}
	return nil
}

// ValidatePendingForkLinks checks the branch side of admission. The normal fork
// loader verifies each complete group, but cannot see a deleted root or an
// orphan branch outside the links it traverses.
func ValidatePendingForkLinks(ctx context.Context, db store.DBTX) error {
	id, err := dbgen.New(db).FindUnlinkedPendingForkBranch(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: pending fork branch %s lacks its allocated parent link", errs.ErrManualRecovery, id)
}

// Either side of the durable parent/child relation identifies a live branch.
// A linked operation with a changed command must never be dispatched as an independent clone.
func pendingForkBranch(ctx context.Context, db store.DBTX, id string) (bool, error) {
	row, err := dbgen.New(db).ForkBranchDispatch(ctx, id)
	if err != nil || operation.IsTerminal(row.Status) {
		return false, err
	}
	var payload struct {
		Command *struct {
			Action string `json:"action"`
		} `json:"command"`
	}
	payloadAction := ""
	if len(row.Request) > 0 {
		if err := json.Unmarshal(row.Request, &payload); err != nil {
			return false, fmt.Errorf("%w: fork branch %s has unreadable request: %v", errs.ErrManualRecovery, id, err)
		}
		if payload.Command != nil {
			payloadAction = payload.Command.Action
		}
	}
	if row.CommandAction != payloadAction {
		return false, fmt.Errorf("%w: fork branch %s lost its admitted command", errs.ErrManualRecovery, id)
	}
	if row.Linked != 0 && row.CommandAction != "fork_branch" {
		return false, fmt.Errorf("%w: fork branch %s lost its admitted command", errs.ErrManualRecovery, id)
	}
	return row.CommandAction == "fork_branch", nil
}

// DispatchForkBranchRetirement claims live fork branches before independent
// dispatch takes worker custody. Only an already pending retirement may run.
func (p *Provisioner) DispatchForkBranchRetirement(id string) (bool, error) {
	if p.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot dispatch a branch", errs.ErrManualRecovery)
	}
	branch, err := pendingForkBranch(p.ctx, p.store.Database, id)
	if err != nil || !branch {
		return false, err
	}
	pending, err := p.directPolicies.PendingRetirement(p.ctx, id)
	if err != nil || !pending {
		return true, err
	}
	p.workers.Start(id, func() error {
		_, err := p.directPolicies.ResumePendingRetirement(p.ctx, id)
		return err
	})
	return true, nil
}

// Resume executes an independently admitted provision. A live fork branch
// requires the proof passed by the parent dispatcher to resumeForkBranch.
func (p *Provisioner) Resume(id string) error {
	branch, err := pendingForkBranch(p.ctx, p.store.Database, id)
	if err != nil {
		return err
	}
	if branch {
		return fmt.Errorf("%w: pending fork branch %s requires its allocated batch", errs.ErrInterrupted, id)
	}
	return p.provisioning.Resume(id)
}

// resumeForkBranch accepts a member of the complete batch verified by the fork
// owner. Only the parent dispatcher enters provisioning with this proof.
func (p *Provisioner) resumeForkBranch(branch ForkBranch) error {
	return p.provisioning.ResumeGeneration(branch.Child.Candidate, ownership.StepInputRef{
		OperationID: branch.Child.ID,
		InputHash:   branch.ResourceHash,
	})
}

// ProvisionAdmission joins one preflight request to its business transaction
// participants. Supply's bare port cannot supply claim credentials or placement
// on an existing sandbox.
type ProvisionAdmission struct {
	Request supply.ProvisionRequest
	Restore *snapshotAdmission
	Claim   *ClaimAdmission
	// CallerRole freezes the tenant command role for provisioned child
	// operations that are not tenant claims themselves (fork branches).
	CallerRole string
	Target     *ProvisionTarget
}

type ProvisionTarget struct {
	Activation    *Settings
	Birth         *ownership.SandboxBirth
	SlotHolder    string
	Budget        *quota.SlotBudget
	NewSandboxID  string
	Sandbox       ownership.SandboxRecord
	SlotOperation string
	Parent        machine.ResourceParent
}

// ProvisionCapacity is the node's fixed admission budget for VM reservations.
type ProvisionCapacity struct {
	MaxMemoryMiB int64
	MaxVCPUs     int
	SafetyBytes  int64
}

// Fits reports whether a new VM allocation fits all three host limits at admission.
func (capacity ProvisionCapacity) Fits(freeBytes int64, held, peak quota.HostBound) bool {
	remainingMemory := capacity.MaxMemoryMiB - held.MemoryMiB
	remainingCPUs := int64(capacity.MaxVCPUs) - held.CPUs
	return held.FitsDisk(freeBytes, capacity.SafetyBytes, peak.Bytes) &&
		peak.MemoryMiB <= remainingMemory && peak.CPUs <= remainingCPUs
}

type provisionalSpecParent interface {
	// ProvisioningSpec returns the parent-authorized spec when provisioning precedes supply publication.
	ProvisioningSpec() (supply.ProvisionSpec, bool)
}

func provisionalSpec(parent machine.ResourceParent) (supply.ProvisionSpec, bool) {
	if provider, ok := parent.(provisionalSpecParent); ok {
		return provider.ProvisioningSpec()
	}
	return supply.ProvisionSpec{}, false
}

// ProvisionSlotClaim binds the current sandbox and restore source to the
// original funded slot holder. It is verified in the allocation transaction.
type ProvisionSlotClaim struct {
	Sandbox ownership.SandboxRecord
	Source  machine.SnapshotSource
	Holder  string
}

type ProvisionTargetValidator interface {
	// ValidateProvisionTarget verifies the slot claim and resolves its authorized destination in the admission transaction.
	ValidateProvisionTarget(ctx context.Context, tx *sql.Tx, claim ProvisionSlotClaim) (*machine.QuotaDestination, error)
}

func (admission *LifecycleAdmission) ValidateProvisionTarget(_ context.Context, _ *sql.Tx, claim ProvisionSlotClaim) (*machine.QuotaDestination, error) {
	record, source, holder := claim.Sandbox, claim.Source, claim.Holder
	if admission == nil || admission.Input.Command.Action != "resume" || record.State != "paused" || record.VMID != "" || record.Instance != "" || record.SnapshotID != source.Snapshot.ID || holder != "sleep:"+record.ID {
		return nil, fmt.Errorf("%w: resume target differs from frozen sleep responsibility", errs.ErrConflict)
	}
	return &machine.QuotaDestination{
		OperationID: admission.Parent.ID,
		Kind:        "sleep",
		ID:          record.ID,
		SnapshotID:  record.SnapshotID,
	}, nil
}

// AdmitBare exposes only the undelivered build/refill subset of resource admission.
// It shares the original transaction, gate, workers and continuous VM guard.
func (p *Provisioner) AdmitBare(ctx context.Context, request supply.ProvisionRequest, target supply.BareTarget) (operation.State, error) {
	var restore *snapshotAdmission
	if target.PublishedSnapshot != nil {
		restore = PublishedSnapshot(*target.PublishedSnapshot)
	}
	return p.Admit(ctx, ProvisionAdmission{
		Request: request,
		Restore: restore,
		Target: &ProvisionTarget{
			NewSandboxID: target.NewSandboxID,
			Budget:       target.Budget,
			Parent:       target.Parent,
		},
	})
}
