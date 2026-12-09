// Package dataplane owns the live side of Silo: readiness admission,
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
	"slices"
	"sync"

	"github.com/woxQAQ/silo/internal/egress"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
)

// InstanceInspector observes live VMM runtime state for a resource.
type InstanceInspector interface {
	// Inspect observes the identified VM instance and reports uncertainty as an error.
	Inspect(ctx context.Context, resource hosttypes.Resource) (hosttypes.Observation, error)
}

// PlaneGuest opens raw Workload portal streams to an admitted guest instance.
type PlaneGuest interface {
	// Connect opens a raw Workload stream to the admitted instance. The caller owns the connection.
	Connect(ctx context.Context, resource hosttypes.Resource) (net.Conn, error)
	// Forward negotiates a TCP forward through the Workload portal and returns the connected stream.
	Forward(ctx context.Context, resource hosttypes.Resource, port int) (net.Conn, error)
}

// Egress observes and revokes in-process host egress bindings for admitted sandboxes.
type Egress interface {
	// Binding returns the currently active egress binding metadata for sandboxID, if any.
	Binding(sandboxID string) (egress.Binding, bool)
	// Revoke tears down any active egress binding for sandboxID.
	Revoke(sandboxID string) error
}

type PlaneOptions struct {
	Epoch       string
	PreviewKeys PreviewKeySet
}

type PlaneDependencies struct {
	Backend               InstanceInspector
	Guest                 PlaneGuest
	SandboxLifecycleLocks *syncutil.KeyedLocks[string]
	SandboxConfigLocks    *syncutil.KeyedLocks[string]
	Lifetime              *syncutil.Lifetime
	Connections           *Connections
	Sandbox               *sandbox.Service
	Egress                Egress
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
	// previewKey signs newly minted preview capability URLs.
	// previousPreviewKey (optional) remains accepted during one rotation window.
	previewKey         []byte
	previousPreviewKey []byte
	catalog            *sandbox.Catalog
	sandbox            *sandbox.Service
	egress             Egress
	backend            InstanceInspector
	guest              PlaneGuest
}

func NewPlane(state *store.State, dependencies PlaneDependencies, options PlaneOptions) *Plane {
	handle := state.Handle()
	currentKey := slices.Clone(options.PreviewKeys.Current)
	previousKey := slices.Clone(options.PreviewKeys.Previous)
	if len(currentKey) == 0 {
		currentKey = newProcessKey()
		previousKey = nil
	}
	return &Plane{
		store:                 handle,
		ctx:                   dependencies.Lifetime.Context(),
		lifetime:              dependencies.Lifetime,
		sandboxLifecycleLocks: dependencies.SandboxLifecycleLocks,
		sandboxConfigLocks:    dependencies.SandboxConfigLocks,
		connections:           dependencies.Connections,
		bindingErrors:         make(map[string]error),
		epoch:                 options.Epoch,
		previewKey:            currentKey,
		previousPreviewKey:    previousKey,
		catalog:               sandbox.NewCatalog(handle.Database, handle.Directory),
		sandbox:               dependencies.Sandbox,
		egress:                dependencies.Egress,
		backend:               dependencies.Backend,
		guest:                 dependencies.Guest,
	}
}

// newProcessKey generates an ephemeral preview signing key when no persisted
// key set is supplied (e.g. isolated tests constructing Plane directly).
func newProcessKey() []byte {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		panic(err)
	}
	return key[:]
}

// previewMAC signs length-delimited preview fields with the active signing key.
func (p *Plane) previewMAC(context string, parts ...string) string {
	return computePreviewMAC(p.previewKey, context, parts...)
}

// verifyPreviewMAC checks signature against the active signing key and, when
// present, the prior key retained for one rotation window.
func (p *Plane) verifyPreviewMAC(signature, context string, parts ...string) bool {
	if hmac.Equal([]byte(signature), []byte(computePreviewMAC(p.previewKey, context, parts...))) {
		return true
	}
	if len(p.previousPreviewKey) > 0 && hmac.Equal([]byte(signature), []byte(computePreviewMAC(p.previousPreviewKey, context, parts...))) {
		return true
	}
	return false
}

func computePreviewMAC(key []byte, context string, parts ...string) string {
	mac := hmac.New(sha256.New, key)
	_, _ = fmt.Fprintf(mac, "%d:", len(context))
	_, _ = mac.Write([]byte(context))
	for _, part := range parts {
		_, _ = fmt.Fprintf(mac, "%d:", len(part))
		_, _ = mac.Write([]byte(part))
	}
	return hex.EncodeToString(mac.Sum(nil))
}
