package dataplane

import (
	"fmt"
	"net"
	"sync"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
)

type closeWriter interface {
	// CloseWrite sends EOF to the peer while leaving the read side open.
	CloseWrite() error
}

// connectionIdentity pins the configuration that authorized a socket. Later
// settings or instances cannot upgrade this socket's original admission.
type connectionIdentity struct {
	SandboxID  string
	Instance   string
	Generation string
}

// trackedConnection wraps a tracked data-plane stream owned by one Connections tracker.
type trackedConnection struct {
	net.Conn

	owner    *Connections
	identity connectionIdentity
	done     chan struct{}
	once     sync.Once
}

func (c *trackedConnection) Identity() connectionIdentity {
	return c.identity
}

func (c *trackedConnection) Done() <-chan struct{} {
	return c.done
}

func (c *trackedConnection) BelongsTo(owner *Connections) bool {
	return c.owner == owner
}

func (c *trackedConnection) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		close(c.done)
		c.owner.remove(c)
	})
	return err
}

func (c *trackedConnection) CloseWrite() error {
	if half, ok := c.Conn.(closeWriter); ok {
		return half.CloseWrite()
	}
	return nil
}

// Connections tracks admitted live data-plane sockets and coordinates their
// registration with daemon shutdown so CloseAll snapshots every socket admitted
// before the lifetime barrier.
type Connections struct {
	mu             sync.Mutex
	lifetime       *workflow.Lifetime
	manualRecovery bool
	bySandbox      map[string]map[*trackedConnection]struct{}
}

// NewConnections creates a process-local connection tracker bound to lifetime.
func NewConnections(lifetime *workflow.Lifetime, manualRecovery bool) *Connections {
	return &Connections{
		lifetime:       lifetime,
		manualRecovery: manualRecovery,
		bySandbox:      make(map[string]map[*trackedConnection]struct{}),
	}
}

// Closing reports whether new data-plane socket registrations are blocked.
func (c *Connections) Closing() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lifetime.Closing() || c.manualRecovery
}

// track atomically verifies the lifetime barrier, acquires one lifetime hold
// for the connection's lease-enforcement goroutine, and registers conn under
// identity. On failure conn is closed before returning.
func (c *Connections) track(conn net.Conn, identity connectionIdentity) (*trackedConnection, error) {
	c.mu.Lock()
	if c.manualRecovery || !c.lifetime.Begin() {
		c.mu.Unlock()
		_ = conn.Close()
		return nil, fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
	}
	tracked := &trackedConnection{
		Conn:     conn,
		owner:    c,
		identity: identity,
		done:     make(chan struct{}),
	}
	if c.bySandbox[identity.SandboxID] == nil {
		c.bySandbox[identity.SandboxID] = make(map[*trackedConnection]struct{})
	}
	c.bySandbox[identity.SandboxID][tracked] = struct{}{}
	c.mu.Unlock()
	return tracked, nil
}

func (c *Connections) remove(conn *trackedConnection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	set := c.bySandbox[conn.identity.SandboxID]
	delete(set, conn)
	if len(set) == 0 {
		delete(c.bySandbox, conn.identity.SandboxID)
	}
}

// CloseSandboxConnections closes a snapshot of every tracked data connection
// for sandboxID so revocation unregisters each socket without holding the lock.
func (c *Connections) CloseSandboxConnections(sandboxID string) {
	c.mu.Lock()
	var snapshot []*trackedConnection
	for conn := range c.bySandbox[sandboxID] {
		snapshot = append(snapshot, conn)
	}
	c.mu.Unlock()
	for _, conn := range snapshot {
		_ = conn.Close()
	}
}

// CloseAll closes a snapshot of every tracked connection across all sandboxes.
// Called after Lifetime enters closing state, the snapshot covers every socket
// registered before the barrier.
func (c *Connections) CloseAll() {
	c.mu.Lock()
	var snapshot []*trackedConnection
	for _, set := range c.bySandbox {
		for conn := range set {
			snapshot = append(snapshot, conn)
		}
	}
	c.mu.Unlock()
	for _, conn := range snapshot {
		_ = conn.Close()
	}
}
