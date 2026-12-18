package core

import (
	"context"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// CreateSandbox creates a namespace-private Sandbox (published at Revision=1)
// from a ready public Image or a ready same-namespace Snapshot under
// (namespace, idempotencyKey) coalescing and persisted 3-phase side-effect
// tracking. Creation is rejected with Unavailable when Draining is enabled,
// enforces hard capacity reservation prior to physical I/O, and binds
// silo-egress before resuming restored Snapshot vCPUs or opening the Admission
// Gate. Failures prior to the irreversible publication boundary roll back
// provisioned volumes, instances, ledger reservations, and pre_effect keys.
func (s *Service) CreateSandbox(ctx context.Context, namespace, idempotencyKey string, req types.CreateSandboxRequest) (types.Sandbox, error) {
	panic("unimplemented")
}

// GetSandbox fetches a Sandbox within namespace, returning NotFound across
// namespaces without revealing existence.
func (s *Service) GetSandbox(ctx context.Context, namespace, sandboxID string) (types.Sandbox, error) {
	panic("unimplemented")
}

// ListSandboxes lists Sandboxes strictly within namespace.
func (s *Service) ListSandboxes(ctx context.Context, namespace string, req types.ListSandboxesRequest) (types.ListSandboxesResponse, error) {
	panic("unimplemented")
}

// RenewSandbox extends a running or paused Sandbox's lease window (TTLSeconds
// and ExpiresAt = now + TTLSeconds) under idempotency protection and optional
// ExpectedRevision CAS, incrementing Revision by 1 without touching the live
// Instance or AdmissionGate.
func (s *Service) RenewSandbox(ctx context.Context, namespace, idempotencyKey string, req types.RenewSandboxRequest) (types.Sandbox, error) {
	panic("unimplemented")
}

// SetEgress atomically updates host-side outbound allowlist and SealedBlob
// under the Sandbox's Level 2 lock and optional ExpectedRevision CAS,
// incrementing Revision by 1 with zero guest interaction. On a running Sandbox,
// silo-egress swaps policy atomically and severs only non-compliant outbound
// flows while keeping inbound AdmissionGate streams open; invalid policies
// clear pending state with zero side effects. On a paused Sandbox, the new
// policy is persisted for the next Resume while preserving SleepSnapshotID.
func (s *Service) SetEgress(ctx context.Context, namespace, idempotencyKey string, req types.SetEgressRequest) (types.Sandbox, error) {
	panic("unimplemented")
}

// PauseSandbox suspends a running Sandbox into paused state under its Level 2
// lock and optional ExpectedRevision CAS. After reserving sleep snapshot disk
// capacity and persisting PendingOpPause, it revokes access before switching:
// stopping liveness monitoring, synchronously severing inbound streams via
// AdmissionGate.CloseAndSever, and revoking outbound egress via RevokeEgress,
// then quiescing the guest, pausing the VMM, saving state, sealing the internal
// sleep snapshot, committing paused (Revision+1) with the Instance marked
// releasing, and driving physical teardown via TeardownReleasingInstance.
func (s *Service) PauseSandbox(ctx context.Context, namespace, idempotencyKey string, req types.PauseSandboxRequest) (types.Sandbox, error) {
	panic("unimplemented")
}

// ResumeSandbox restores a paused Sandbox onto a fresh Instance under its
// Level 2 lock and optional ExpectedRevision CAS. It verifies compatibility of
// the internal sleep snapshot, reserves new Instance capacity, restores with
// Resume=false, binds silo-egress while vCPUs remain paused, resumes the VMM,
// runs guest hygiene activation (preserving identity while resetting stale
// workloads), commits running (Revision+1) while marking the superseded sleep
// snapshot deleting, opens the AdmissionGate with liveness monitoring, and
// physically removes the old sleep snapshot.
func (s *Service) ResumeSandbox(ctx context.Context, namespace, idempotencyKey string, req types.ResumeSandboxRequest) (types.Sandbox, error) {
	panic("unimplemented")
}

// DestroySandbox idempotently terminates a Sandbox under its Level 2 lock and
// optional ExpectedRevision CAS (returning NotFound across namespaces and
// Conflict when a non-zero ExpectedRevision disagrees even if already
// destroyed). For non-destroyed Sandboxes, it stops liveness monitoring,
// closes and removes the AdmissionGate, revokes egress, marks active instances
// releasing and any internal sleep snapshot deleting, commits destroyed
// (Revision+1), and drives physical teardown and snapshot reclamation.
func (s *Service) DestroySandbox(ctx context.Context, namespace, idempotencyKey string, req types.DestroySandboxRequest) error {
	panic("unimplemented")
}

// TeardownReleasingInstance drives physical teardown (runtime.DestroyInstance
// followed by storage.RemoveInstanceVolume) for an Instance in releasing state.
// Only after both succeed does it persist MarkInstanceReleased and synchronize
// CapacityLedger. If cgroup teardown returns runtime.ErrReleaseBlocked, the
// Instance stays in releasing so its hard capacity remains charged.
func (s *Service) TeardownReleasingInstance(ctx context.Context, inst store.InstanceRecord) error {
	unlock, err := s.teardowns.Acquire(ctx, inst.ID)
	if err != nil {
		return err
	}
	defer unlock()

	// Recheck persisted ownership before destructive I/O. A queued retry may
	// outlive the release, and an interrupted launch may have no receipt.
	if err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		inst, err = r.GetInstance(inst.ID)
		return err
	}); err != nil {
		return err
	}
	if inst.State == store.InstanceStateReleased {
		return nil
	}
	if inst.State != store.InstanceStateReleasing {
		return types.NewError(types.ErrCodeConflict, "instance.teardown", "", nil)
	}
	target := runtime.DestroyTarget{
		InstanceID: inst.ID,
		CgroupPath: inst.CgroupPath,
		BootID:     inst.BootID,
	}
	if err := s.cfg.Runtime.DestroyInstance(ctx, target); err != nil {
		return err
	}
	if err := s.cfg.Storage.RemoveInstanceVolume(ctx, inst.ID); err != nil {
		return err
	}
	now := s.cfg.Clock()
	return s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		return tx.MarkInstanceReleased(inst.ID, now)
	})
}
