// Package dataplane owns the live side of Haven: readiness admission,
// tracked connection handoff, lease enforcement, audits and preview
// capabilities. Durable operation workflows live in the capability
// packages; this package only guards what is live right now.
package dataplane

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"sync"

	loomtypes "github.com/woxQAQ/haven/loom/types"

	"github.com/woxQAQ/haven/ephemeral"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/store"
)

type PlaneBackend interface {
	// Inspect observes the identified instance and reports uncertainty as an error.
	Inspect(ctx context.Context, resource loomtypes.Resource) (loomtypes.Observation, error)
}

type PlaneGuest interface {
	// Connect opens a raw Workload stream to the admitted instance. The caller owns the connection.
	Connect(ctx context.Context, resource loomtypes.Resource) (net.Conn, error)
	// Forward negotiates a TCP forward through the Workload portal and returns the connected stream.
	Forward(ctx context.Context, resource loomtypes.Resource, port int) (net.Conn, error)
}

type PlaneOptions struct {
	Backend PlaneBackend
	Guest   PlaneGuest
	Epoch   string
}

type PlaneDependencies struct {
	RegistrationMu        *sync.Mutex
	SandboxLifecycleLocks *execution.KeyedLocks[string]
	SandboxConfigLocks    *execution.KeyedLocks[string]
	Lifetime              *execution.Lifetime
	Registry              *ephemeral.Registry
	AdmissionPolicy       *sandbox.AdmissionPolicy
	Sandboxes             *sandbox.Sandboxes
	Lifecycle             *sandbox.Lifecycle
	OperationMonitor      *operation.Monitor
	Activations           *sandbox.Activations
}

// Plane owns live admission, tracked socket handoff, lease enforcement and preview
// capabilities. All setup and connections borrow the application's one Lifetime.
type Plane struct {
	store                 store.Handle
	ctx                   context.Context
	lifetime              *execution.Lifetime
	sandboxLifecycleLocks *execution.KeyedLocks[string]
	sandboxConfigLocks    *execution.KeyedLocks[string]
	wakeupLocks           execution.KeyedLocks[string]
	registrationMu        *sync.Mutex
	registry              *ephemeral.Registry
	epoch                 string
	// previewKey signs preview capability URLs for this process only. Restart
	// invalidates every issued link until re-issuance.
	previewKey       []byte
	catalog          *sandbox.Catalog
	admissionPolicy  *sandbox.AdmissionPolicy
	sandboxes        *sandbox.Sandboxes
	lifecycle        *sandbox.Lifecycle
	operationMonitor *operation.Monitor
	activations      *sandbox.Activations
	opts             PlaneOptions
}

func NewPlane(state *store.State, dependencies PlaneDependencies, options PlaneOptions) *Plane {
	return &Plane{
		store:                 state.Handle(),
		ctx:                   dependencies.Lifetime.Context(),
		lifetime:              dependencies.Lifetime,
		sandboxLifecycleLocks: dependencies.SandboxLifecycleLocks,
		sandboxConfigLocks:    dependencies.SandboxConfigLocks,
		registrationMu:        dependencies.RegistrationMu,
		registry:              dependencies.Registry,
		epoch:                 options.Epoch,
		previewKey:            newProcessKey(),
		catalog:               sandbox.NewCatalog(state.Database()),
		admissionPolicy:       dependencies.AdmissionPolicy,
		sandboxes:             dependencies.Sandboxes,
		lifecycle:             dependencies.Lifecycle,
		operationMonitor:      dependencies.OperationMonitor,
		activations:           dependencies.Activations,
		opts:                  options,
	}
}

// newProcessKey generates the ephemeral preview signing key for this process.
func newProcessKey() []byte {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		panic(err)
	}
	return key[:]
}

// previewMAC signs length-delimited preview fields with the process-local key.
func (p *Plane) previewMAC(context string, parts ...string) string {
	mac := hmac.New(sha256.New, p.previewKey)
	_, _ = fmt.Fprintf(mac, "%d:", len(context))
	_, _ = mac.Write([]byte(context))
	for _, part := range parts {
		_, _ = fmt.Fprintf(mac, "%d:", len(part))
		_, _ = mac.Write([]byte(part))
	}
	return hex.EncodeToString(mac.Sum(nil))
}
