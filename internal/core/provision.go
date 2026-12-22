package core

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

func (s *Service) create(ctx context.Context, ns string, req types.CreateSandboxRequest, e *IdempotencyExecution) (json.RawMessage, error) {
	if req.Source.Kind == types.SandboxSourceImage && !types.IsSHA256Digest(req.Source.ID) {
		digest, err := s.resolveCreateImage(ctx, ns, req.Source)
		if err != nil {
			return nil, err
		}
		req.Source.ID = digest
	}
	now := s.cfg.Clock()
	box := store.SandboxRecord{
		PendingOp:  store.PendingOpCreate,
		TTLSeconds: req.TTLSeconds,
		SealedBlob: req.Egress.SealedBlob,
		Sandbox: types.Sandbox{
			ID:           e.TargetID(),
			Namespace:    ns,
			State:        types.SandboxStateCreating,
			Revision:     1,
			Source:       req.Source,
			Shape:        req.Shape,
			Labels:       req.Labels,
			Guest:        req.Guest,
			Lifecycle:    req.Lifecycle,
			AllowedHosts: req.Egress.AllowedHosts,
			CreatedAt:    now,
			UpdatedAt:    now,
			ExpiresAt:    now.Add(time.Duration(req.TTLSeconds) * time.Second),
		},
	}
	return s.provision(ctx, box, e)
}

func (s *Service) resume(ctx context.Context, box store.SandboxRecord, e *IdempotencyExecution) (json.RawMessage, error) {
	if box.Sandbox.State != types.SandboxStatePaused || box.SleepSnapshotID == "" || !s.cfg.Clock().Before(box.Sandbox.ExpiresAt) {
		return nil, types.NewError(types.ErrCodeConflict, "resume", "", nil)
	}
	return s.provision(ctx, box, e)
}

type provisionPlan struct {
	backingBytes uint64
	box          store.SandboxRecord
	source       launchSource
	instance     store.InstanceRecord
	execution    *IdempotencyExecution
}

func checkDraining(r store.Reader) error {
	state, err := r.GetNodeState()
	if err != nil {
		return err
	}
	if state.Draining {
		return types.NewError(types.ErrCodeUnavailable, "provision.draining", "", nil)
	}
	return nil
}

func (p *provisionPlan) readSource(r store.Reader) error {
	if err := checkDraining(r); err != nil {
		return err
	}
	box := &p.box
	v := &box.Sandbox
	p.source.resetIdentity = v.State == types.SandboxStateCreating
	digest := v.Source.ID
	var snap store.SnapshotRecord
	var err error
	if v.State == types.SandboxStatePaused {
		snap, err = r.GetInternalSnapshot(box.SleepSnapshotID)
		if err != nil {
			return err
		}
		if snap.InternalSandboxID != v.ID || snap.Snapshot.Namespace != v.Namespace {
			return types.NewError(types.ErrCodeNotFound, "resume.snapshot", "", nil)
		}
	} else if v.Source.Kind == types.SandboxSourceSnapshot {
		snap, err = r.GetSnapshot(v.Namespace, v.Source.ID)
		if err != nil {
			return err
		}
	}
	if snap.Snapshot.ID != "" {
		if snap.Snapshot.State != types.SnapshotStateReady {
			return types.NewError(types.ErrCodeConflict, "provision.snapshot", "", nil)
		}
		if snap.Snapshot.Shape != v.Shape {
			return types.NewError(types.ErrCodeInvalidInput, "provision.shape", "", nil)
		}
		digest = snap.Snapshot.ImageDigest
		p.source.snapshot = &snap
	}
	im, err := r.GetImage(digest)
	if err != nil {
		return err
	}
	if im.Image.State != types.ImageStateReady {
		if v.Source.Kind == types.SandboxSourceImage && v.State == types.SandboxStateCreating {
			return types.NewError(types.ErrCodeNotFound, "provision.image", "", nil)
		}
		return types.NewError(types.ErrCodeConflict, "provision.image", "", nil)
	}
	if v.State == types.SandboxStateCreating {
		box.BaseImageDigest = digest
		defaults := im.Image.DefaultGuest
		if defaults.Env == nil {
			defaults.Env = make(map[string]string)
		}
		maps.Copy(defaults.Env, v.Guest.Env)
		v.Guest.Env = defaults.Env
		v.Guest.Workdir = cmp.Or(v.Guest.Workdir, defaults.Workdir)
		v.Guest.User = cmp.Or(v.Guest.User, defaults.User)
	} else if digest != box.BaseImageDigest {
		return types.NewError(types.ErrCodeIncompatible, "resume.image", "", nil)
	}
	p.source.image = im
	return nil
}

func (s *Service) verifySource(ctx context.Context, src launchSource) error {
	if src.image.Image.Arch != s.cfg.HostArch {
		return types.NewError(types.ErrCodeIncompatible, "provision.arch", "", nil)
	}
	if src.snapshot == nil {
		return nil
	}
	snap := src.snapshot.Snapshot
	fingerprint, err := s.cfg.Runtime.CompatFingerprint()
	if err != nil {
		return err
	}
	if snap.CompatFingerprint != fingerprint {
		return types.NewError(types.ErrCodeIncompatible, "provision.fingerprint", "", nil)
	}
	_, err = s.cfg.Storage.VerifySnapshotCompat(ctx, storage.VerifySnapshotRequest{
		SnapshotID:                snap.ID,
		ExpectedImageDigest:       snap.ImageDigest,
		ExpectedShape:             snap.Shape,
		ExpectedArch:              s.cfg.HostArch,
		ExpectedCompatFingerprint: fingerprint,
	})
	return err
}

func (s *Service) provision(ctx context.Context, box store.SandboxRecord, e *IdempotencyExecution) (json.RawMessage, error) {
	s.foreground.Add(1)
	defer s.foreground.Add(-1)
	plan := provisionPlan{
		box:       box,
		execution: e,
	}
	if err := s.db.ReadTx(ctx, plan.readSource); err != nil {
		return nil, err
	}
	if err := s.verifySource(ctx, plan.source); err != nil {
		return nil, err
	}
	if box.Sandbox.State == types.SandboxStateCreating && box.Sandbox.Source.Kind == types.SandboxSourceImage {
		s.standby.recordProvision(standbyTuple{
			ImageDigest: plan.box.BaseImageDigest,
			Shape:       box.Sandbox.Shape,
		})
		hit, err := s.claimStandby(ctx, &plan)
		if err != nil {
			return nil, err
		}
		if hit {
			return s.executePlan(ctx, plan)
		}
	}
	res, err := s.AcquireCapacityWithPreemption(ctx, shapeCapacity(box.Sandbox.Shape))
	if err != nil {
		return nil, err
	}
	defer s.ledger.Release(res)
	if err := s.reserveInstance(ctx, &plan, res); err != nil {
		return nil, err
	}
	return s.executePlan(ctx, plan)
}

func shapeCapacity(shape types.Shape) types.Capacity {
	return types.Capacity{
		VCPUs:     shape.VCPUs,
		MemoryMiB: uint64(shape.MemoryMiB),
		DiskBytes: uint64(shape.DiskMiB) << 20,
	}
}

func (s *Service) executePlan(ctx context.Context, plan provisionPlan) (json.RawMessage, error) {
	box := plan.box
	receipt, err := s.launch(ctx, plan)
	var response json.RawMessage
	if err == nil {
		response, err = s.publishInstance(ctx, &plan, receipt)
	}
	if err != nil {
		return nil, errors.Join(err, s.rollbackInstance(ctx, plan))
	}
	s.gates.GetOrCreate(box.Sandbox.ID).Open(receipt.InstanceID, receipt.Endpoints.VsockSocketPath)
	s.monitor.Watch(box.Sandbox.ID, plan.instance)
	return response, nil
}

// The sandbox and the one-way claim must be visible together. A miss
// rolls the insertion back, so cold provisioning can reserve independently.
func (s *Service) claimStandby(ctx context.Context, p *provisionPlan) (bool, error) {
	if s.ledger.Snapshot().PreemptibleStandby.VCPUs == 0 {
		return false, nil
	}
	now := s.cfg.Clock()
	var miss bool
	err := s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		if err := checkDraining(tx); err != nil {
			return err
		}
		if err := tx.CreateSandbox(p.box); err != nil {
			return err
		}
		inst, err := tx.ClaimStandbyInstance(store.ClaimStandbyRequest{
			SandboxID:   p.box.Sandbox.ID,
			ImageDigest: p.box.BaseImageDigest,
			Shape:       p.box.Sandbox.Shape,
			UpdatedAt:   now,
		})
		miss = isMissing(err)
		if err == nil {
			p.instance = inst
			p.source.standby = true
		}
		return err
	})
	if miss {
		return false, nil
	}
	return err == nil, err
}

func (s *Service) planInstance(op string) (runtime.DestroyTarget, error) {
	id, err := s.cfg.IDGenerator("inst")
	if err != nil {
		return runtime.DestroyTarget{}, err
	}
	target, err := s.cfg.Runtime.PlanInstance(id)
	if err != nil {
		return runtime.DestroyTarget{}, err
	}
	if target.InstanceID != id || target.BootID == "" || target.CgroupPath == "" {
		return runtime.DestroyTarget{}, types.NewError(types.ErrCodeUnavailable, op, "", nil)
	}
	return target, nil
}

func (s *Service) reserveInstance(ctx context.Context, p *provisionPlan, res *Reservation) error {
	target, err := s.planInstance("provision.plan")
	if err != nil {
		return err
	}
	id := target.InstanceID
	now := s.cfg.Clock()
	v := p.box.Sandbox
	if !now.Before(v.ExpiresAt) {
		return types.NewError(types.ErrCodeConflict, "provision.expired", "", nil)
	}
	p.instance = store.InstanceRecord{
		ID:           id,
		SandboxID:    v.ID,
		ImageDigest:  p.box.BaseImageDigest,
		State:        store.InstanceStateStarting,
		Shape:        v.Shape,
		BackingBytes: p.backingBytes,
		CgroupPath:   target.CgroupPath,
		BootID:       target.BootID,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if p.source.snapshot != nil {
		p.instance.SourceSnapshotID = p.source.snapshot.Snapshot.ID
	}
	return s.ledger.write(ctx, s.db, res, func(tx store.Tx) error {
		if err := checkDraining(tx); err != nil {
			return err
		}
		if v.State == types.SandboxStateCreating {
			if err := tx.CreateSandbox(p.box); err != nil {
				return err
			}
		} else {
			if _, err := tx.SetSandboxPending(store.SandboxPendingUpdate{
				Namespace:        v.Namespace,
				SandboxID:        v.ID,
				ExpectedRevision: v.Revision,
				PendingOp:        store.PendingOpResume,
				UpdatedAt:        now,
			}); err != nil {
				return err
			}
			if err := p.execution.CrossedEffectTx(tx, now); err != nil {
				return err
			}
		}
		return tx.CreateInstance(p.instance)
	})
}

func (s *Service) publishInstance(ctx context.Context, p *provisionPlan, receipt runtime.InstanceReceipt) (json.RawMessage, error) {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	now := s.cfg.Clock()
	v := p.box.Sandbox
	if !now.Before(v.ExpiresAt) {
		return nil, types.NewError(types.ErrCodeConflict, "publish.expired", "", nil)
	}
	var response json.RawMessage
	err = s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		if err := tx.MarkInstanceActive(p.instance.ID, raw, now); err != nil {
			return err
		}
		running, err := tx.CommitSandboxTransition(store.SandboxTransitionUpdate{
			Namespace:        v.Namespace,
			SandboxID:        v.ID,
			ExpectedRevision: v.Revision,
			NextState:        types.SandboxStateRunning,
			UpdatedAt:        now,
		})
		if err != nil {
			return err
		}
		// The restored instance pins this source until its COW mappings are gone.
		if p.box.SleepSnapshotID != "" {
			if err := tx.MarkInternalSnapshotDeleting(p.box.SleepSnapshotID, now); err != nil {
				return err
			}
		}
		response, err = completeSandbox(tx, p.execution, running, now)
		return err
	})
	if err != nil {
		return nil, err
	}
	p.instance.Receipt = raw
	p.instance.State = store.InstanceStateActive
	p.instance.UpdatedAt = now
	return response, nil
}

func (s *Service) rollbackInstance(ctx context.Context, p provisionPlan) error {
	base := context.WithoutCancel(ctx)
	v := p.box.Sandbox
	revoke, cancel := context.WithTimeout(base, 10*time.Second)
	_, revokeErr := s.cfg.Egress.RevokeEgress(revoke, protocol.RevokeEgressRequest{
		InstanceID: p.instance.ID,
		SandboxID:  v.ID,
	})
	cancel()
	cleanup, cancel := context.WithTimeout(base, time.Minute)
	defer cancel()
	now := s.cfg.Clock()
	err := s.ledger.write(cleanup, s.db, nil, func(tx store.Tx) error {
		current, err := tx.GetInstance(p.instance.ID)
		if err != nil {
			return err
		}
		if current.State != store.InstanceStateStarting {
			return types.NewError(types.ErrCodeConflict, "provision.rollback", "", nil)
		}
		if err := tx.MarkInstanceReleasing(p.instance.ID, now); err != nil {
			return err
		}
		if v.State == types.SandboxStatePaused {
			return tx.ClearSandboxPending(v.ID, now)
		}
		_, err = tx.CommitSandboxTransition(store.SandboxTransitionUpdate{
			Namespace:        v.Namespace,
			SandboxID:        v.ID,
			ExpectedRevision: v.Revision,
			NextState:        types.SandboxStateDestroyed,
			UpdatedAt:        now,
		})
		return err
	})
	if err != nil {
		return errors.Join(revokeErr, err)
	}
	return errors.Join(revokeErr, s.TeardownReleasingInstance(cleanup, p.instance))
}
