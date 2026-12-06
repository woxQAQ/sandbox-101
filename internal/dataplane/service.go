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

	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// PlaneGuest opens raw Workload portal streams to an admitted guest instance.
type PlaneGuest interface {
	// Connect opens a raw Workload stream to the admitted instance. The caller owns the connection.
	Connect(ctx context.Context, resource loomtypes.Resource) (net.Conn, error)
	// Forward negotiates a TCP forward through the Workload portal and returns the connected stream.
	Forward(ctx context.Context, resource loomtypes.Resource, port int) (net.Conn, error)
}

type PlaneOptions struct {
	Epoch string
}

type PlaneDependencies struct {
	Backend               machine.InstanceInspector
	Guest                 PlaneGuest
	SandboxLifecycleLocks *workflow.KeyedLocks[string]
	SandboxConfigLocks    *workflow.KeyedLocks[string]
	Lifetime              *workflow.Lifetime
	Connections           *Connections
	Sandboxes             *sandbox.Sandboxes
	Lifecycle             *sandbox.Lifecycle
	OperationMonitor      *workflow.Monitor
	Activations           *sandbox.Activations
}

// Plane owns live admission, tracked socket handoff, lease enforcement and preview
// capabilities. All setup and connections borrow the application's one Lifetime.
type Plane struct {
	store                 store.Handle
	ctx                   context.Context
	lifetime              *workflow.Lifetime
	sandboxLifecycleLocks *workflow.KeyedLocks[string]
	sandboxConfigLocks    *workflow.KeyedLocks[string]
	wakeupLocks           workflow.KeyedLocks[string]
	connections           *Connections
	bindingErrorsMu       sync.Mutex
	bindingErrors         map[string]error
	epoch                 string
	// previewKey signs preview capability URLs for this process only. Restart
	// invalidates every issued link until re-issuance.
	previewKey       []byte
	catalog          *sandbox.Catalog
	sandboxes        *sandbox.Sandboxes
	lifecycle        *sandbox.Lifecycle
	operationMonitor *workflow.Monitor
	activations      *sandbox.Activations
	backend          machine.InstanceInspector
	guest            PlaneGuest
}

func NewPlane(state *store.State, dependencies PlaneDependencies, options PlaneOptions) *Plane {
	return &Plane{
		store:                 state.Handle(),
		ctx:                   dependencies.Lifetime.Context(),
		lifetime:              dependencies.Lifetime,
		sandboxLifecycleLocks: dependencies.SandboxLifecycleLocks,
		sandboxConfigLocks:    dependencies.SandboxConfigLocks,
		connections:           dependencies.Connections,
		bindingErrors:         make(map[string]error),
		epoch:                 options.Epoch,
		previewKey:            newProcessKey(),
		catalog:               sandbox.NewCatalog(state.Database()),
		sandboxes:             dependencies.Sandboxes,
		lifecycle:             dependencies.Lifecycle,
		operationMonitor:      dependencies.OperationMonitor,
		activations:           dependencies.Activations,
		backend:               dependencies.Backend,
		guest:                 dependencies.Guest,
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
