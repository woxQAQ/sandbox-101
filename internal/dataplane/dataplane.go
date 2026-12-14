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
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncx"
)

// InstanceInspector observes live VMM runtime state for a resource.
type InstanceInspector interface {
	// Inspect observes the identified VM instance and reports uncertainty as an error.
	Inspect(ctx context.Context, resource host.Resource) (host.Observation, error)
}

// PlaneGuest opens raw Workload portal streams to an admitted guest instance.
type PlaneGuest interface {
	// Connect opens a raw Workload stream to the admitted instance. The caller owns the connection.
	Connect(ctx context.Context, resource host.Resource) (net.Conn, error)
	// Forward negotiates a TCP forward through the Workload portal and returns the connected stream.
	Forward(ctx context.Context, resource host.Resource, port int) (net.Conn, error)
}

// Egress observes and revokes in-process host egress bindings for admitted sandboxes.
type Egress interface {
	// Binding returns the currently active egress binding metadata for sandboxID, if any.
	Binding(sandboxID string) (egress.Binding, bool)
	// Revoke tears down any active egress binding for sandboxID.
	Revoke(sandboxID string) error
}

type PlaneOptions struct {
	Epoch             string
	PreviewKeys       PreviewKeySet
	AutoResumeTimeout time.Duration
}

type PlaneDependencies struct {
	Backend      InstanceInspector
	Guest        PlaneGuest
	SandboxLocks *sandbox.Locks
	Lifetime     *syncx.Lifetime
	Connections  *Connections
	Sandbox      *sandbox.Service
	Egress       Egress
}

// Plane owns live admission, tracked socket handoff, lease enforcement, and preview
// capabilities. All setup and connections borrow the application's one Lifetime.
type Plane struct {
	store                 store.Handle
	ctx                   context.Context
	lifetime              *syncx.Lifetime
	sandboxLifecycleLocks *syncx.KeyedLocks[string]
	sandboxConfigLocks    *syncx.KeyedLocks[string]
	wakeups               singleflight.Group
	autoResumeTimeout     time.Duration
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

func NewPlane(handle store.Handle, dependencies PlaneDependencies, options PlaneOptions) *Plane {
	currentKey := slices.Clone(options.PreviewKeys.Current)
	previousKey := slices.Clone(options.PreviewKeys.Previous)
	if len(currentKey) == 0 {
		currentKey = newProcessKey()
		previousKey = nil
	}
	locks := dependencies.SandboxLocks
	if locks == nil {
		locks = sandbox.NewLocks()
	}
	autoResumeTimeout := options.AutoResumeTimeout
	if autoResumeTimeout <= 0 {
		autoResumeTimeout = DefaultAutoResumeTimeout
	}
	return &Plane{
		store:                 handle,
		ctx:                   dependencies.Lifetime.Context(),
		lifetime:              dependencies.Lifetime,
		sandboxLifecycleLocks: locks.Lifecycle,
		sandboxConfigLocks:    locks.Config,
		autoResumeTimeout:     autoResumeTimeout,
		connections:           dependencies.Connections,
		bindingErrors:         make(map[string]error),
		epoch:                 options.Epoch,
		previewKey:            currentKey,
		previousPreviewKey:    previousKey,
		catalog:               sandbox.NewCatalog(handle),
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

// SignCapability signs length-delimited capability fields under a domain-separated
// purpose tag using the node-private signing key set.
func (p *Plane) SignCapability(purpose string, parts ...string) string {
	return p.previewMAC(purpose, parts...)
}

// VerifyCapability validates signature against the active signing key and, when
// present, the previous key retained for one offline rotation window.
func (p *Plane) VerifyCapability(signature, purpose string, parts ...string) bool {
	return p.verifyPreviewMAC(signature, purpose, parts...)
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
