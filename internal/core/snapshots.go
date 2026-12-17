package core

import (
	"context"

	"github.com/woxQAQ/silo/types"
)

// CaptureSnapshot captures an immutable namespace-private full machine Snapshot
// from a running same-namespace Sandbox under idempotency protection and the
// Sandbox's Level 2 lock without advancing Sandbox.Revision. New admissions are
// held (existing streams remain open) across guest FIFREEZE, VMM pause, state
// save, and atomic Snapshot sealing, and the parent VM always resumes (or fails
// closed to failed rev+1 if resume fails).
func (s *Service) CaptureSnapshot(ctx context.Context, namespace, idempotencyKey string, req types.CaptureSnapshotRequest) (types.Snapshot, error) {
	panic("unimplemented")
}

// GetSnapshot returns a user-visible Snapshot in namespace (returning NotFound
// across namespaces or for internal Pause sleep snapshots).
func (s *Service) GetSnapshot(ctx context.Context, namespace, snapshotID string) (types.Snapshot, error) {
	panic("unimplemented")
}

// ListSnapshots lists user-visible Snapshots in namespace.
func (s *Service) ListSnapshots(ctx context.Context, namespace string, req types.ListSnapshotsRequest) (types.ListSnapshotsResponse, error) {
	panic("unimplemented")
}

// DeleteSnapshot marks an unreferenced user-visible Snapshot in namespace
// deleting (NotFound across namespaces or for internal sleep snapshots;
// Conflict when referenced by non-destroyed Sandboxes or unreleased Instances)
// and reclaims storage immediately once zero unreleased instances remain.
func (s *Service) DeleteSnapshot(ctx context.Context, namespace, idempotencyKey string, req types.DeleteSnapshotRequest) error {
	panic("unimplemented")
}
