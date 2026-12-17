package core

import "context"

// ReconcileStartup runs to completion before any Admin UDS or Business TCP
// listener accepts traffic (with all AdmissionGates initially closed):
//  1. Records the current host BootID in NodeState and sweeps stale staging
//     directories via storage.CleanStaging.
//  2. Seals all persisted crossed_effect idempotency records as
//     IdempotencyOutcomeUnknown (preserving pre-bound TargetIDs) and deletes
//     stale pre_effect entries.
//  3. Reconciles Sandboxes, Instances, and Snapshots against egress.Ping and
//     persisted receipts:
//     - running with empty PendingOp: executes triple-verified
//     runtime.VerifyAndAdopt; matching VMStateRunning instances re-bind
//     egress, open AdmissionGate, and resume monitoring without changing
//     Sandbox.Revision; mismatches revoke egress, mark releasing, and fail
//     the Sandbox (Revision+1).
//     - paused with intact internal sleep snapshot interrupted during
//     PendingOpResume: marks the partial replacement Instance releasing and
//     clears PendingOp back to paused cleanly.
//     - PendingOpDestroy: converges to destroyed (Revision+1) with associated
//     carriers marked releasing and sleep snapshots marked deleting.
//     - Other interrupted in-flight ops or damaged sleep snapshots: revokes
//     egress, marks partial carriers releasing/deleting, and transitions to
//     failed (Revision+1).
//     - Invalidates leftover Standby Cache instances via
//     MarkAllStandbyReleasing, drives TeardownReleasingInstance for all
//     releasing instances, runs ReclaimDeletingSources, and synchronizes
//     CapacityLedger from store.
func (s *Service) ReconcileStartup(ctx context.Context) error {
	panic("unimplemented")
}

// RunPeriodicMaintenance drives lease expiration convergence, releasing
// instance teardown backoff retries (tracking StuckReleasingCount), dynamic
// Standby Cache replenishment/eviction, deleting-source reclamation, and
// archival of aged released Instance records.
func (s *Service) RunPeriodicMaintenance(ctx context.Context) error {
	panic("unimplemented")
}

// ReconcileExpiredSandboxes converges expired Sandboxes according to each
// Sandbox's Lifecycle.OnExpire policy (pause or destroy; expired failed
// Sandboxes always converge to destroyed).
func (s *Service) ReconcileExpiredSandboxes(ctx context.Context) error {
	panic("unimplemented")
}

// RetryReleasingInstances retries physical teardown for lingering releasing
// instances with backoff and returns the count of instances stuck beyond
// Config.StuckReleasingAge for NodeStatus.StuckReleasingCount reporting.
func (s *Service) RetryReleasingInstances(ctx context.Context) (int, error) {
	panic("unimplemented")
}
