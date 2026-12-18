package core

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

var errStandbyInvalidated = errors.New("standby invalidated during boot")

// ReplenishStandbyCache allows only one maintenance pass to spend a plan.
// Foreground reservations and claims never wait for this lock.
func (s *Service) ReplenishStandbyCache(ctx context.Context) error {
	if !s.standby.maintenance.TryLock() {
		return ctx.Err()
	}
	defer s.standby.maintenance.Unlock()
	var entries []store.InstanceRecord
	var draining bool
	read := func(r store.Reader) error {
		state, err := r.GetNodeState()
		if err != nil {
			return err
		}
		draining = state.Draining
		entries, err = r.ListEvictableStandbyInstances(-1)
		return err
	}
	if err := s.db.ReadTx(ctx, read); err != nil {
		return err
	}
	evict := s.standby.SelectEvictions(entries, draining)
	for _, inst := range evict {
		if err := s.evictStandby(ctx, inst); err != nil {
			return err
		}
	}
	if draining || s.foreground.Load() != 0 {
		return ctx.Err()
	}
	if len(evict) > 0 {
		if err := s.db.ReadTx(ctx, read); err != nil || draining {
			return err
		}
	}
	for _, tuple := range s.standby.PlanReplenish(entries, s.ledger.Snapshot().RawFree) {
		if s.foreground.Load() != 0 {
			return ctx.Err()
		}
		if err := s.prewarm(ctx, tuple); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *Service) prewarm(ctx context.Context, tuple StandbyTuple) error {
	id, err := s.cfg.IDGenerator("inst")
	if err != nil {
		return err
	}
	target, err := s.cfg.Runtime.PlanInstance(id)
	if err != nil {
		return err
	}
	if target.InstanceID != id || target.BootID == "" || target.CgroupPath == "" {
		return types.NewError(types.ErrCodeUnavailable, "standby.plan", "", nil)
	}
	// Fence even the first externally visible starting row. Invalidation can
	// proceed during boot, but physical teardown must wait for the last I/O.
	unlock, err := s.teardowns.Acquire(ctx, id)
	if err != nil {
		return err
	}
	now := s.cfg.Clock()
	inst := store.InstanceRecord{
		ID:          id,
		ImageDigest: tuple.ImageDigest,
		Shape:       tuple.Shape,
		State:       store.InstanceStateStarting,
		CgroupPath:  target.CgroupPath,
		BootID:      target.BootID,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	image, err := s.reserveStandby(ctx, inst)
	if err != nil || image == nil {
		unlock()
		return err
	}
	err = s.bootStandby(ctx, inst, *image)
	unlock()
	if err != nil {
		cleanup := s.evictStandby(context.WithoutCancel(ctx), inst)
		if errors.Is(err, errStandbyInvalidated) {
			return cleanup
		}
		return errors.Join(err, cleanup)
	}
	return nil
}

// A plan is advisory. Recheck the source and node in the same transaction
// that pins the image and converts the raw capacity hold into a durable charge.
func (s *Service) reserveStandby(ctx context.Context, inst store.InstanceRecord) (*store.ImageRecord, error) {
	res, err := s.ledger.Reserve(shapeCapacity(inst.Shape))
	if err != nil {
		return nil, nil
	}
	defer s.ledger.Release(res)
	var image *store.ImageRecord
	err = s.ledger.write(ctx, s.db, res, func(tx store.Tx) error {
		state, err := tx.GetNodeState()
		if err != nil || state.Draining || s.foreground.Load() != 0 {
			return err
		}
		im, err := tx.GetImage(inst.ImageDigest)
		if isMissing(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if im.Image.State != types.ImageStateReady || im.Image.Arch != s.cfg.HostArch {
			return nil
		}
		image = &im
		return tx.CreateInstance(inst)
	})
	return image, err
}

func (s *Service) bootStandby(ctx context.Context, inst store.InstanceRecord, image store.ImageRecord) error {
	r, err := s.startVM(ctx, inst, launchSource{
		image: image,
	})
	if err != nil {
		return err
	}
	if r == nil || r.InstanceID != inst.ID || r.CgroupPath != inst.CgroupPath || r.BootID != inst.BootID {
		return errors.New("standby receipt does not match reservation")
	}
	if err := r.Validate(); err != nil {
		return err
	}
	if _, err := s.cfg.Runtime.PingControl(ctx, *r); err != nil {
		return err
	}
	if err := s.cfg.Runtime.PauseVM(ctx, *r); err != nil {
		return err
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	now := s.cfg.Clock()
	return s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		current, err := tx.GetInstance(inst.ID)
		if err != nil {
			return err
		}
		if current.State == store.InstanceStateReleasing {
			return errStandbyInvalidated
		}
		return tx.MarkInstanceStandby(inst.ID, raw, now)
	})
}
