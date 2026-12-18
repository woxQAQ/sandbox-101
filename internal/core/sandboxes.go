package core

import (
	"context"
	"encoding/json"
	"time"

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
	return s.writeSandbox(ctx, namespace, idempotencyKey, sandboxWrite{
		op:      "create",
		request: req,
		apply: func(ctx context.Context, _ store.SandboxRecord, e *IdempotencyExecution) (json.RawMessage, error) {
			return s.create(ctx, namespace, req, e)
		},
	})
}

// GetSandbox fetches a Sandbox within namespace, returning NotFound across
// namespaces without revealing existence.
func (s *Service) GetSandbox(ctx context.Context, namespace, sandboxID string) (types.Sandbox, error) {
	rec, err := s.sandboxRecord(ctx, namespace, sandboxID)
	return rec.Sandbox, err
}

// ListSandboxes lists Sandboxes strictly within namespace.
func (s *Service) ListSandboxes(ctx context.Context, namespace string, req types.ListSandboxesRequest) (types.ListSandboxesResponse, error) {
	var page types.ListSandboxesResponse
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		rows, next, err := r.ListSandboxes(namespace, req)
		if err != nil {
			return err
		}
		page.NextCursor = next
		page.Sandboxes = make([]types.Sandbox, len(rows))
		for i, rec := range rows {
			page.Sandboxes[i] = rec.Sandbox
		}
		return nil
	})
	return page, err
}

// RenewSandbox extends a running or paused Sandbox's lease window (TTLSeconds
// and ExpiresAt = now + TTLSeconds) under idempotency protection and optional
// ExpectedRevision CAS, incrementing Revision by 1 without touching the live
// Instance or AdmissionGate.
func (s *Service) RenewSandbox(ctx context.Context, namespace, idempotencyKey string, req types.RenewSandboxRequest) (types.Sandbox, error) {
	return s.writeSandbox(ctx, namespace, idempotencyKey, sandboxWrite{
		op:       "renew",
		id:       req.SandboxID,
		expected: req.ExpectedRevision,
		request:  req,
		apply: func(ctx context.Context, box store.SandboxRecord, e *IdempotencyExecution) (json.RawMessage, error) {
			return s.renew(ctx, box, req.TTLSeconds, e)
		},
	})
}

// SetEgress atomically updates host-side outbound allowlist and SealedBlob
// under the Sandbox's Level 2 lock and optional ExpectedRevision CAS,
// incrementing Revision by 1 with zero guest interaction. On a running Sandbox,
// silo-egress swaps policy atomically and severs only non-compliant outbound
// flows while keeping inbound AdmissionGate streams open; invalid policies
// clear pending state with zero side effects. On a paused Sandbox, the new
// policy is persisted for the next Resume while preserving SleepSnapshotID.
func (s *Service) SetEgress(ctx context.Context, namespace, idempotencyKey string, req types.SetEgressRequest) (types.Sandbox, error) {
	return s.writeSandbox(ctx, namespace, idempotencyKey, sandboxWrite{
		op:       "set_egress",
		id:       req.SandboxID,
		expected: req.ExpectedRevision,
		request:  req,
		apply: func(ctx context.Context, box store.SandboxRecord, e *IdempotencyExecution) (json.RawMessage, error) {
			return s.changeEgress(ctx, box, req.Egress, e)
		},
	})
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
	return s.writeSandbox(ctx, namespace, idempotencyKey, sandboxWrite{
		op:       "pause",
		id:       req.SandboxID,
		expected: req.ExpectedRevision,
		request:  req,
		apply:    s.pause,
	})
}

// ResumeSandbox restores a paused Sandbox onto a fresh Instance under its
// Level 2 lock and optional ExpectedRevision CAS. It verifies compatibility of
// the internal sleep snapshot, reserves new Instance capacity, restores with
// Resume=false, binds silo-egress while vCPUs remain paused, resumes the VMM,
// runs guest hygiene activation (preserving identity while resetting stale
// workloads), commits running (Revision+1) while marking the superseded sleep
// snapshot deleting, opens the AdmissionGate with liveness monitoring, and
// retires the sleep snapshot once its last mapping is released.
func (s *Service) ResumeSandbox(ctx context.Context, namespace, idempotencyKey string, req types.ResumeSandboxRequest) (types.Sandbox, error) {
	return s.writeSandbox(ctx, namespace, idempotencyKey, sandboxWrite{
		op:       "resume",
		id:       req.SandboxID,
		expected: req.ExpectedRevision,
		request:  req,
		apply:    s.resume,
	})
}

// DestroySandbox idempotently terminates a Sandbox under its Level 2 lock and
// optional ExpectedRevision CAS (returning NotFound across namespaces and
// Conflict when a non-zero ExpectedRevision disagrees even if already
// destroyed). For non-destroyed Sandboxes, it stops liveness monitoring,
// closes and removes the AdmissionGate, revokes egress, marks active instances
// releasing and any internal sleep snapshot deleting, commits destroyed
// (Revision+1), and drives physical teardown and snapshot reclamation.
func (s *Service) DestroySandbox(ctx context.Context, namespace, idempotencyKey string, req types.DestroySandboxRequest) error {
	_, err := s.writeSandbox(ctx, namespace, idempotencyKey, sandboxWrite{
		op:       "destroy",
		id:       req.SandboxID,
		expected: req.ExpectedRevision,
		request:  req,
		apply:    s.destroy,
	})
	return err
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

type sandboxWrite struct {
	op       string
	id       string
	expected uint64
	request  interface{ Validate() error }
	apply    func(context.Context, store.SandboxRecord, *IdempotencyExecution) (json.RawMessage, error)
}

func (s *Service) sandboxRecord(ctx context.Context, namespace, id string) (store.SandboxRecord, error) {
	var rec store.SandboxRecord
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		rec, err = r.GetSandbox(namespace, id)
		return err
	})
	return rec, err
}

func (s *Service) writeSandbox(ctx context.Context, ns, key string, w sandboxWrite) (types.Sandbox, error) {
	if err := w.request.Validate(); err != nil || ns == "" {
		return types.Sandbox{}, types.NewError(types.ErrCodeInvalidInput, w.op, "", err)
	}
	hash, err := HashRequest(w.op, w.request)
	if err != nil {
		return types.Sandbox{}, err
	}
	spec := IdempotencySpec{
		Namespace:   ns,
		Key:         key,
		Op:          w.op,
		RequestHash: hash,
		NewTargetID: func() (string, error) {
			if w.id != "" {
				return w.id, nil
			}
			return s.cfg.IDGenerator("sb")
		},
	}
	out, err := s.idem.Execute(ctx, spec, func(ctx context.Context, e *IdempotencyExecution) (json.RawMessage, error) {
		unlock, err := s.locks.Acquire(ctx, e.TargetID())
		if err != nil {
			return nil, types.NewError(types.ErrCodeUnavailable, w.op, "", err)
		}
		defer unlock()
		var box store.SandboxRecord
		if w.id != "" {
			box, err = s.sandboxRecord(ctx, ns, w.id)
			if err != nil {
				return nil, err
			}
			if w.expected != 0 && w.expected != box.Sandbox.Revision {
				return nil, types.NewError(types.ErrCodeConflict, w.op, "", nil)
			}
			if box.PendingOp != store.PendingOpNone && w.op != "destroy" {
				return nil, types.NewError(types.ErrCodeConflict, w.op, "", nil)
			}
		}
		return w.apply(ctx, box, e)
	})
	if err != nil {
		return types.Sandbox{}, err
	}
	var box types.Sandbox
	if w.op != "destroy" {
		err = json.Unmarshal(out.ResponseJSON, &box)
	}
	return box, err
}

func completeSandbox(tx store.Tx, e *IdempotencyExecution, box store.SandboxRecord, now time.Time) (json.RawMessage, error) {
	response, err := json.Marshal(box.Sandbox)
	if err != nil {
		return nil, err
	}
	return response, e.CompleteTx(tx, response, now)
}

func (s *Service) renew(ctx context.Context, box store.SandboxRecord, ttl uint64, e *IdempotencyExecution) (json.RawMessage, error) {
	now := s.cfg.Clock()
	p := box.Sandbox
	if !now.Before(p.ExpiresAt) {
		return nil, types.NewError(types.ErrCodeConflict, "renew.expired", "", nil)
	}
	var response json.RawMessage
	err := s.db.WriteTx(ctx, func(tx store.Tx) error {
		renewed, err := tx.RenewSandbox(store.RenewSandboxUpdate{
			Namespace:        p.Namespace,
			SandboxID:        p.ID,
			ExpectedRevision: p.Revision,
			TTLSeconds:       ttl,
			ExpiresAt:        now.Add(time.Duration(ttl) * time.Second),
			UpdatedAt:        now,
		})
		if err != nil {
			return err
		}
		response, err = completeSandbox(tx, e, renewed, now)
		return err
	})
	if err == nil && p.State == types.SandboxStateRunning {
		s.autoRenew.RecordRenewed(p.ID, now)
	}
	return response, err
}
