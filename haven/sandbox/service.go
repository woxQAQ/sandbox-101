// Package sandbox owns stable sandbox identity, settings and catalog facts.
package sandbox

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

// SandboxBackend contains the Loom effects needed during claim and configure.
type SandboxBackend interface {
	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loomtypes.Config) error
	// SetNetworkEnabled sets the host network link state for the identified instance.
	SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error
}

type SandboxDependencies struct {
	Backend                SandboxBackend
	Guest                  ActivationGuest
	Fault                  func(string) error
	StoreWriteMu           *sync.Mutex
	TenantIdempotencyLocks *operation.IdempotencyLocks
	SandboxConfigLocks     *execution.KeyedLocks[string]
	Workers                *execution.Workers
	Closing                authorization.ClosingReader
	Registry               *ephemeral.Registry
	SnapshotProofs         machine.SnapshotProofs
	Finalizer              *operation.Finalizer
	CommandIdentity        *operation.RetryIdentity
	AdmissionPolicy        *AdmissionPolicy
	Availability           *atomic.Bool
	OperationMonitor       *operation.Monitor
	Activations            *Activations
	WarmClaims             *WarmClaims
	Provisioning           *Provisioner
	DirectPolicies         *machine.DirectPolicies
}

// Sandboxes owns logical sandbox claim and configuration admission. Resource
// execution and activation remain in their services with the same shared guards.
type Sandboxes struct {
	store                  store.Handle
	ctx                    context.Context
	storeWriteMu           *sync.Mutex
	tenantIdempotencyLocks *operation.IdempotencyLocks
	sandboxConfigLocks     *execution.KeyedLocks[string]
	workers                *execution.Workers
	closing                authorization.ClosingReader
	registry               *ephemeral.Registry
	snapshotProofs         machine.SnapshotProofs
	identity               *operation.RetryIdentity
	admissionPolicy        *AdmissionPolicy
	availability           *atomic.Bool
	operationMonitor       *operation.Monitor
	activations            *Activations
	warmClaims             *WarmClaims
	provisioning           *Provisioner
	directPolicies         *machine.DirectPolicies
	backend                SandboxBackend
	guest                  ActivationGuest
	injectFault            func(string) error
	finalizer              *operation.Finalizer
}

func NewSandboxes(state *store.State, dependencies SandboxDependencies) *Sandboxes {
	return &Sandboxes{
		store:                  state.Handle(),
		ctx:                    dependencies.Workers.Context(),
		storeWriteMu:           dependencies.StoreWriteMu,
		tenantIdempotencyLocks: dependencies.TenantIdempotencyLocks,
		sandboxConfigLocks:     dependencies.SandboxConfigLocks,
		workers:                dependencies.Workers,
		closing:                dependencies.Closing,
		registry:               dependencies.Registry,
		snapshotProofs:         dependencies.SnapshotProofs,
		identity:               dependencies.CommandIdentity,
		admissionPolicy:        dependencies.AdmissionPolicy,
		availability:           dependencies.Availability,
		operationMonitor:       dependencies.OperationMonitor,
		activations:            dependencies.Activations,
		warmClaims:             dependencies.WarmClaims,
		provisioning:           dependencies.Provisioning,
		directPolicies:         dependencies.DirectPolicies,
		backend:                dependencies.Backend,
		guest:                  dependencies.Guest,
		injectFault:            dependencies.Fault,
		finalizer:              dependencies.Finalizer,
	}
}

func (sb *Sandboxes) fault(point string) error {
	if sb.injectFault != nil {
		return sb.injectFault(point)
	}
	return nil
}

// resumeIfAccepted returns the operation matching the retry and schedules
// unfinished work for resumption when automatic recovery is enabled.
func (sb *Sandboxes) resumeIfAccepted(ctx context.Context, principal authorization.Principal, key string, command operation.Intent) (operation.State, bool, error) {
	accepted, found, err := sb.identity.Existing(ctx, principal, key, command)
	if found && err == nil && !operation.IsTerminal(accepted.Status) {
		sb.dispatch(accepted.ID)
	}
	return accepted, found, err
}

func (sb *Sandboxes) dispatch(id string) {
	if sb.store.ManualRecovery {
		return
	}
	sb.workers.Start(id, func() error {
		if handled, err := sb.directPolicies.ResumePendingRetirement(sb.ctx, id); handled || err != nil {
			return err
		}
		if handled, err := sb.warmClaims.Resume(id); handled || err != nil {
			return err
		}
		if handled, err := sb.activations.Resume(id); handled || err != nil {
			return err
		}
		return sb.provisioning.Resume(id)
	})
}

func (sb *Sandboxes) checkConfigurationOpen() error {
	if sb.closing.Closing() || sb.store.ManualRecovery {
		return fmt.Errorf("haven is closing")
	}
	return nil
}
