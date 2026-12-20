package core

import (
	"context"
	"errors"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// AcquireCapacityWithPreemption only spends capacity confirmed free by the
// ledger. The store lists unclaimed candidates oldest first.
func (s *Service) AcquireCapacityWithPreemption(ctx context.Context, delta types.Capacity) (*Reservation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	res, err := s.ledger.Reserve(delta)
	if err == nil || !capacityFits(s.ledger.Snapshot().Available, delta) {
		return res, err
	}
	var candidates []store.InstanceRecord
	if err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		candidates, err = r.ListEvictableStandbyInstances(-1)
		return err
	}); err != nil {
		return nil, err
	}
	for _, inst := range candidates {
		if err := s.evictStandby(ctx, inst); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		res, err = s.ledger.Reserve(delta)
		if err == nil {
			break
		}
	}
	return res, err
}

// A candidate can be claimed between selection and the write. In particular,
// starting also describes an already claimed instance awaiting activation.
func (s *Service) evictStandby(ctx context.Context, candidate store.InstanceRecord) error {
	now := s.cfg.Clock()
	var release bool
	err := s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		inst, err := tx.GetInstance(candidate.ID)
		if isMissing(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !cacheMember(inst) {
			// An in-flight prewarm may have outlived a timed-out drain.
			release = inst.SandboxID == "" && inst.State == store.InstanceStateReleasing
			return nil
		}
		release = true
		return tx.MarkInstanceReleasing(inst.ID, now)
	})
	if err != nil || !release {
		return err
	}
	attempt, cancel := context.WithTimeout(ctx, s.cfg.StandbyPreemptTimeout)
	defer cancel()
	err = s.TeardownReleasingInstance(attempt, candidate)
	if errors.Is(err, runtime.ErrReleaseBlocked) || errors.Is(err, context.DeadlineExceeded) {
		return ctx.Err()
	}
	return err
}
