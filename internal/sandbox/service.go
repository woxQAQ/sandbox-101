// Package sandbox owns stable sandbox identity, settings and catalog facts.
package sandbox

import (
	"context"

	"github.com/woxQAQ/haven/internal/auth"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// sandboxBackend contains the Loom effects needed during claim and configure.
type sandboxBackend interface {
	// ValidateHostConfig validates the requested VM configuration against this host.
	ValidateHostConfig(ctx context.Context, config loomtypes.Config) error
	// SetNetworkEnabled sets the host network link state for the identified instance.
	SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error
}

type sandboxDependencies struct {
	Shared

	Backend        sandboxBackend
	Guest          ActivationGuest
	Fault          func(string) error
	SnapshotProofs machine.SnapshotProofs
	Activations    *Activations
	WarmClaims     WarmClaimer
	Provisioning   *Provisioner
}

// Sandboxes owns logical sandbox claim and configuration admission. Resource
// execution and activation remain in their services with the same shared guards.
type Sandboxes struct {
	store                  store.Handle
	ctx                    context.Context
	tenantIdempotencyLocks *workflow.IdempotencyLocks
	sandboxConfigLocks     *workflow.KeyedLocks[string]
	dispatcher             *workflow.Dispatcher
	admissionGate          *workflow.AdmissionGate
	connections            ConnectionRevoker
	snapshotProofs         machine.SnapshotProofs
	identity               *workflow.RetryIdentity
	admissionPolicy        *AdmissionPolicy
	operationMonitor       *workflow.Monitor
	activations            *Activations
	warmClaims             WarmClaimer
	provisioning           *Provisioner
	backend                sandboxBackend
	guest                  ActivationGuest
	injectFault            func(string) error
	finalizer              *workflow.Finalizer
}

func newSandboxes(state *store.State, dependencies sandboxDependencies) *Sandboxes {
	rt := dependencies.Runtime
	return &Sandboxes{
		store:                  state.Handle(),
		ctx:                    rt.Lifetime.Context(),
		tenantIdempotencyLocks: dependencies.TenantIdempotencyLocks,
		sandboxConfigLocks:     dependencies.SandboxConfigLocks,
		dispatcher:             rt.Dispatcher,
		admissionGate:          rt.AdmissionGate,
		connections:            dependencies.Connections,
		snapshotProofs:         dependencies.SnapshotProofs,
		identity:               rt.RetryIdentity,
		admissionPolicy:        dependencies.AdmissionPolicy,
		operationMonitor:       rt.Monitor,
		activations:            dependencies.Activations,
		warmClaims:             dependencies.WarmClaims,
		provisioning:           dependencies.Provisioning,
		backend:                dependencies.Backend,
		guest:                  dependencies.Guest,
		injectFault:            dependencies.Fault,
		finalizer:              rt.Finalizer,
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
func (sb *Sandboxes) resumeIfAccepted(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, bool, error) {
	accepted, found, err := sb.identity.Existing(ctx, principal, key, command)
	if found && err == nil && !workflow.IsTerminal(accepted.Status) {
		sb.dispatcher.Dispatch(accepted.ID)
	}
	return accepted, found, err
}
