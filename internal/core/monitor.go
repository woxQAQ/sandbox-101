package core

import (
	"context"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
)

// InstanceFailureHandler is invoked by InstanceMonitor when a watched running
// VMM instance exits unexpectedly or fails liveness verification outside an
// intentional Pause or Destroy transition.
type InstanceFailureHandler func(ctx context.Context, sandboxID, instanceID, reason string)

// InstanceMonitor watches live VMM instances bound to running Sandboxes and
// reports unexpected exits or liveness loss via InstanceFailureHandler.
// Intentional Pause or Destroy transitions call Unwatch before tearing down
// the VMM so expected exits are never misclassified as failures.
type InstanceMonitor struct{}

// NewInstanceMonitor constructs an InstanceMonitor that probes watched
// instances through rt every interval and dispatches unexpected exits to
// onFailure.
func NewInstanceMonitor(rt runtime.Manager, interval time.Duration, onFailure InstanceFailureHandler) *InstanceMonitor {
	panic("unimplemented")
}

// Watch begins monitoring inst for sandboxID until Unwatch or Close is called
// or an unexpected failure triggers onFailure.
func (m *InstanceMonitor) Watch(sandboxID string, inst store.InstanceRecord) {
	panic("unimplemented")
}

// Unwatch stops monitoring (sandboxID, instanceID) prior to intentional Pause,
// Destroy, or shutdown.
func (m *InstanceMonitor) Unwatch(sandboxID, instanceID string) {
	panic("unimplemented")
}

// Close terminates all active liveness watchers and waits for their background
// loops to exit.
func (m *InstanceMonitor) Close() {
	panic("unimplemented")
}

// HandleInstanceFailure handles an unexpected VMM exit or liveness loss for
// (sandboxID, instanceID): it acquires the Sandbox's Level 2 lock, confirms
// the Sandbox is still running and bound to instanceID, synchronously severs
// inbound streams via AdmissionGate.CloseAndSever, revokes egress, commits
// MarkInstanceReleasing and CommitSandboxTransition(failed, reason, Revision+1)
// in store, and drives physical teardown via TeardownReleasingInstance.
func (s *Service) HandleInstanceFailure(ctx context.Context, sandboxID, instanceID, reason string) error {
	panic("unimplemented")
}
