package core

import (
	"context"
	"sync"

	"github.com/woxQAQ/silo/types"
)

// Strict in-memory lock hierarchy (never acquire out of order, and never wait
// on memory locks or external host/VMM/storage/IPC I/O inside store.WriteTx):
//   Level 1: in-flight coalescing map short mutex (IdempotencyCoordinator / ImportCoalescer / WakeCoalescer)
//   Level 2: per-Sandbox lifecycle mutex (SandboxLockTable)
//   Level 3: per-Sandbox binary AdmissionGate mutex (AdmissionRegistry / AdmissionGate)
//   Level 4: CapacityLedger mutex and store.WriteTx single-writer lock

// SandboxLockTable serializes lifecycle transitions and online Capture windows.
type SandboxLockTable struct {
	mu    sync.Mutex
	locks map[string]*sandboxLock
}

type sandboxLock struct {
	busy chan struct{}
	refs int // Includes waiters so a handoff cannot split the lock.
}

func NewSandboxLockTable() *SandboxLockTable {
	return &SandboxLockTable{
		locks: make(map[string]*sandboxLock),
	}
}

// Acquire locks sandboxID until release is called or returns ctx.Err() while waiting.
func (t *SandboxLockTable) Acquire(ctx context.Context, sandboxID string) (func(), error) {
	t.mu.Lock()
	lock := t.locks[sandboxID]
	if lock == nil {
		lock = &sandboxLock{
			busy: make(chan struct{}, 1),
		}
		t.locks[sandboxID] = lock
	}
	lock.refs++
	t.mu.Unlock()

	drop := func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		lock.refs--
		if lock.refs == 0 {
			delete(t.locks, sandboxID)
		}
	}
	select {
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	case lock.busy <- struct{}{}:
		release := sync.OnceFunc(func() {
			<-lock.busy
			drop()
		})
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		return release, nil
	}
}

// AdmissionGate is closed when current is nil. Retired gates cannot reopen.
type AdmissionGate struct {
	mu      sync.Mutex
	current *admissionBinding
	retired bool
}

// Waiters and resume callbacks belong to one opening, even if the same
// instance is rebound before a waiter wakes up.
type admissionBinding struct {
	instanceID string
	path       string
	streams    map[context.Context]context.CancelFunc
	holds      int
	resume     chan struct{}
}

func NewAdmissionGate() *AdmissionGate {
	return &AdmissionGate{}
}

// Open publishes the endpoint after hygiene reset, netns setup and egress binding.
func (g *AdmissionGate) Open(instanceID, vsockSocketPath string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.retired {
		return
	}
	if b := g.current; b != nil && b.instanceID == instanceID && b.path == vsockSocketPath {
		return
	}
	g.severLocked()
	if instanceID != "" && vsockSocketPath != "" {
		g.current = &admissionBinding{
			instanceID: instanceID,
			path:       vsockSocketPath,
			streams:    make(map[context.Context]context.CancelFunc),
		}
	}
}

// HoldNewAdmissions suspends new streams during Capture until all holds end.
func (g *AdmissionGate) HoldNewAdmissions() func() {
	g.mu.Lock()
	defer g.mu.Unlock()
	b := g.current
	if b == nil {
		return func() {}
	}
	if b.holds == 0 {
		b.resume = make(chan struct{})
	}
	b.holds++
	return sync.OnceFunc(func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.current == b {
			b.holds--
			if b.holds == 0 {
				close(b.resume)
				b.resume = nil
			}
		}
	})
}

// Admit waits out Capture and registers a revocable ticket for direct vsock bridging.
func (g *AdmissionGate) Admit(ctx context.Context, sandboxID string) (*WorkloadTicket, error) {
	g.mu.Lock()
	b := g.current
	for b != nil && g.current == b && b.resume != nil {
		resume := b.resume
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-resume:
		}
		g.mu.Lock()
	}
	defer g.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil || g.current != b {
		return nil, types.NewError(types.ErrCodeUnavailable, "admit", "", nil)
	}
	stream, cancel := context.WithCancel(ctx)
	b.streams[stream] = cancel
	return &WorkloadTicket{
		SandboxID:       sandboxID,
		InstanceID:      b.instanceID,
		VsockSocketPath: b.path,
		Context:         stream,
		Release: func() {
			cancel()
			g.mu.Lock()
			delete(b.streams, stream)
			g.mu.Unlock()
		},
	}, nil
}

// CloseAndSever synchronously cancels all streams before reopening is possible.
func (g *AdmissionGate) CloseAndSever() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.severLocked()
}

func (g *AdmissionGate) severLocked() {
	b := g.current
	if b == nil {
		return
	}
	g.current = nil
	if b.resume != nil {
		close(b.resume)
	}
	for _, cancel := range b.streams {
		cancel()
	}
	b.streams = nil
}

func (g *AdmissionGate) retire() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.retired = true
	g.severLocked()
}

func (g *AdmissionGate) InstanceID() (string, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.current == nil {
		return "", false
	}
	return g.current.instanceID, true
}

// AdmissionRegistry owns one gate per sandbox until removal or shutdown.
type AdmissionRegistry struct {
	mu    sync.Mutex
	gates map[string]*AdmissionGate // nil after CloseAll
}

func NewAdmissionRegistry() *AdmissionRegistry {
	return &AdmissionRegistry{
		gates: make(map[string]*AdmissionGate),
	}
}

func (r *AdmissionRegistry) GetOrCreate(sandboxID string) *AdmissionGate {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gates == nil {
		return &AdmissionGate{
			retired: true,
		}
	}
	if r.gates[sandboxID] == nil {
		r.gates[sandboxID] = NewAdmissionGate()
	}
	return r.gates[sandboxID]
}

func (r *AdmissionRegistry) Get(sandboxID string) (*AdmissionGate, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	g, ok := r.gates[sandboxID]
	return g, ok
}

func (r *AdmissionRegistry) CloseAndRemove(sandboxID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g := r.gates[sandboxID]; g != nil {
		g.retire()
		delete(r.gates, sandboxID)
	}
}

// CloseAll permanently disables admission and severs every stream on shutdown.
func (r *AdmissionRegistry) CloseAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, g := range r.gates {
		g.retire()
	}
	r.gates = nil
}
