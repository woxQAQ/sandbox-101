// Package dataplane owns the live side of Haven: readiness admission,
// tracked connection handoff, lease enforcement, audits, and preview
// capabilities. Control-plane lifecycle mutations live in internal/sandbox.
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
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/syncutil"
)

// InstanceInspector observes live VMM runtime state for a resource.
type InstanceInspector interface {
	// Inspect observes the identified VM instance and reports uncertainty as an error.
	Inspect(ctx context.Context, resource loomtypes.Resource) (loomtypes.Observation, error)
}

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
	Backend               InstanceInspector
	Guest                 PlaneGuest
	SandboxLifecycleLocks *syncutil.KeyedLocks[string]
	SandboxConfigLocks    *syncutil.KeyedLocks[string]
	Lifetime              *syncutil.Lifetime
	Connections           *Connections
	Sandbox               *sandbox.Service
	Activations           *sandbox.Activations
}

// Plane owns live admission, tracked socket handoff, lease enforcement, and preview
// capabilities. All setup and connections borrow the application's one Lifetime.
type Plane struct {
	store                 store.Handle
	ctx                   context.Context
	lifetime              *syncutil.Lifetime
	sandboxLifecycleLocks *syncutil.KeyedLocks[string]
	sandboxConfigLocks    *syncutil.KeyedLocks[string]
	wakeupLocks           syncutil.KeyedLocks[string]
	connections           *Connections
	bindingErrorsMu       sync.Mutex
	bindingErrors         map[string]error
	epoch                 string
	// previewKey signs preview capability URLs for this process only. Restart
	// invalidates every issued link until re-issuance.
	previewKey  []byte
	catalog     *sandbox.Catalog
	sandbox     *sandbox.Service
	activations *sandbox.Activations
	backend     InstanceInspector
	guest       PlaneGuest
}

func NewPlane(state *store.State, dependencies PlaneDependencies, options PlaneOptions) *Plane {
	handle := state.Handle()
	return &Plane{
		store:                 handle,
		ctx:                   dependencies.Lifetime.Context(),
		lifetime:              dependencies.Lifetime,
		sandboxLifecycleLocks: dependencies.SandboxLifecycleLocks,
		sandboxConfigLocks:    dependencies.SandboxConfigLocks,
		connections:           dependencies.Connections,
		bindingErrors:         make(map[string]error),
		epoch:                 options.Epoch,
		previewKey:            newProcessKey(),
		catalog:               sandbox.NewCatalog(handle.Database, handle.Directory),
		sandbox:               dependencies.Sandbox,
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
