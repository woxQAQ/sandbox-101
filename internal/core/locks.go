package core

import "context"

// Strict in-memory lock hierarchy (never acquire out of order, and never wait
// on memory locks or external host/VMM/storage/IPC I/O inside store.WriteTx):
//   Level 1: in-flight coalescing map short mutex (IdempotencyCoordinator / ImportCoalescer / WakeCoalescer)
//   Level 2: per-Sandbox lifecycle mutex (SandboxLockTable)
//   Level 3: per-Sandbox binary AdmissionGate mutex (AdmissionRegistry / AdmissionGate)
//   Level 4: CapacityLedger mutex and store.WriteTx single-writer lock

// SandboxLockTable manages reference-counted Level 2 per-Sandbox lifecycle
// mutexes that serialize state transitions and online Capture windows.
type SandboxLockTable struct{}

// NewSandboxLockTable constructs an empty per-Sandbox lock table.
func NewSandboxLockTable() *SandboxLockTable {
	panic("unimplemented")
}

// Acquire locks sandboxID until the returned release function is invoked, or
// returns ctx.Err() if ctx expires while waiting.
func (t *SandboxLockTable) Acquire(ctx context.Context, sandboxID string) (func(), error) {
	panic("unimplemented")
}

// AdmissionGate is the Level 3 binary memory gate (closed | open(instanceID))
// for one Sandbox. It supports temporarily holding new admissions during online
// Capture without severing existing active streams, and synchronously severing
// every registered inbound stream when CloseAndSever runs.
type AdmissionGate struct{}

// NewAdmissionGate constructs a closed AdmissionGate.
func NewAdmissionGate() *AdmissionGate {
	panic("unimplemented")
}

// Open transitions the gate to open(instanceID, vsockSocketPath) after guest
// hygiene reset, offline netns readiness, and silo-egress binding succeed.
func (g *AdmissionGate) Open(instanceID, vsockSocketPath string) {
	panic("unimplemented")
}

// HoldNewAdmissions suspends new Admit calls during online Capture without
// interrupting existing active workload streams; calling the returned resume
// function unblocks waiting Admit calls.
func (g *AdmissionGate) HoldNewAdmissions() func() {
	panic("unimplemented")
}

// Admit verifies the gate is open (waiting while held for online Capture until
// resumed or ctx cancels), registers a cancelable stream handle, and issues a
// WorkloadTicket for direct vsock bridging.
func (g *AdmissionGate) Admit(ctx context.Context, sandboxID string) (*WorkloadTicket, error) {
	panic("unimplemented")
}

// CloseAndSever atomically closes the gate and synchronously cancels every
// registered active workload stream context.
func (g *AdmissionGate) CloseAndSever() {
	panic("unimplemented")
}

// InstanceID reports the currently open instance ID when the gate is open.
func (g *AdmissionGate) InstanceID() (string, bool) {
	panic("unimplemented")
}

// AdmissionRegistry maps sandbox IDs to their Level 3 AdmissionGate instances.
type AdmissionRegistry struct{}

// NewAdmissionRegistry constructs an empty AdmissionRegistry.
func NewAdmissionRegistry() *AdmissionRegistry {
	panic("unimplemented")
}

// GetOrCreate returns the existing AdmissionGate for sandboxID or creates a
// closed one.
func (r *AdmissionRegistry) GetOrCreate(sandboxID string) *AdmissionGate {
	panic("unimplemented")
}

// Get returns the AdmissionGate for sandboxID when present.
func (r *AdmissionRegistry) Get(sandboxID string) (*AdmissionGate, bool) {
	panic("unimplemented")
}

// CloseAndRemove closes and severs active streams on sandboxID's gate and
// removes it from the registry.
func (r *AdmissionRegistry) CloseAndRemove(sandboxID string) {
	panic("unimplemented")
}
