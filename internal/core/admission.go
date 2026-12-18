package core

import (
	"context"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// AcquireWorkloadTicket admits against the current binding. Resume takes the
// lifecycle lock itself, so neither the flight nor its waiters may hold it.
func (s *Service) AcquireWorkloadTicket(ctx context.Context, req WorkloadAccessRequest) (*WorkloadTicket, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	for woke := false; ; woke = true {
		release, err := s.locks.Acquire(ctx, req.SandboxID)
		if err != nil {
			return nil, types.NewError(types.ErrCodeUnavailable, "admit.lock", "", err)
		}
		box, err := s.workloadSandbox(ctx, req)
		if err != nil {
			release()
			return nil, err
		}
		if box.Sandbox.State == types.SandboxStateRunning {
			defer release()
			return s.admitRunning(ctx, req, box)
		}
		release()
		// A subsequent Pause wins over this request's completed wake.
		if woke {
			return nil, types.NewError(types.ErrCodeConflict, "admit.wake", "", nil)
		}
		if err := s.wakeOnAccess(ctx, req, box.Sandbox.Revision); err != nil {
			return nil, err
		}
	}
}

func (s *Service) wakeOnAccess(ctx context.Context, req WorkloadAccessRequest, revision uint64) error {
	return s.wake.Do(ctx, req.SandboxID, func(ctx context.Context) error {
		// A prior flight may have finished between observing paused and joining.
		box, err := s.workloadSandbox(ctx, req)
		if err != nil || box.Sandbox.State == types.SandboxStateRunning {
			return err
		}
		if box.Sandbox.Revision != revision {
			return types.NewError(types.ErrCodeConflict, "admit.wake", "", nil)
		}
		_, err = s.ResumeSandbox(ctx, req.Namespace, "", types.ResumeSandboxRequest{
			SandboxID:        req.SandboxID,
			ExpectedRevision: revision,
		})
		return err
	})
}

func (s *Service) workloadSandbox(ctx context.Context, req WorkloadAccessRequest) (store.SandboxRecord, error) {
	box, err := s.sandboxRecord(ctx, req.Namespace, req.SandboxID)
	if err != nil {
		return store.SandboxRecord{}, err
	}
	v := box.Sandbox
	if box.PendingOp != store.PendingOpNone || !s.cfg.Clock().Before(v.ExpiresAt) {
		return store.SandboxRecord{}, types.NewError(types.ErrCodeConflict, "admit", "", nil)
	}
	if v.State == types.SandboxStateRunning {
		return box, nil
	}
	if v.State != types.SandboxStatePaused || !v.Lifecycle.WakeOnAccess {
		return store.SandboxRecord{}, types.NewError(types.ErrCodeConflict, "admit.state", "", nil)
	}
	if !req.AllowWakeOnAccess {
		return store.SandboxRecord{}, types.NewError(types.ErrCodeForbidden, "admit.wake", "", nil)
	}
	return box, nil
}

func (s *Service) admitRunning(ctx context.Context, req WorkloadAccessRequest, box store.SandboxRecord) (*WorkloadTicket, error) {
	gate, ok := s.gates.Get(req.SandboxID)
	if !ok {
		return nil, types.NewError(types.ErrCodeUnavailable, "admit.gate", "", nil)
	}
	ticket, err := gate.Admit(ctx, req.SandboxID)
	if err != nil {
		return nil, err
	}
	now := s.cfg.Clock()
	if !now.Before(box.Sandbox.ExpiresAt) {
		ticket.Release()
		return nil, types.NewError(types.ErrCodeConflict, "admit.lease", "", nil)
	}
	if req.AllowAutoRenew && box.Sandbox.Lifecycle.AutoRenew && s.autoRenew.ShouldRenew(req.SandboxID, box.Sandbox.ExpiresAt) {
		if err := s.renewOnAccess(ticket.Context, box, now); err != nil {
			ticket.Release()
			return nil, err
		}
	}
	return ticket, nil
}

func (s *Service) renewOnAccess(ctx context.Context, box store.SandboxRecord, now time.Time) error {
	v := box.Sandbox
	expires := now.Add(time.Duration(box.TTLSeconds) * time.Second)
	if expires.Before(v.ExpiresAt) {
		expires = v.ExpiresAt
	}
	err := s.db.WriteTx(ctx, func(tx store.Tx) error {
		_, err := tx.RenewSandbox(store.RenewSandboxUpdate{
			Namespace:        v.Namespace,
			SandboxID:        v.ID,
			ExpectedRevision: v.Revision,
			ExpiresAt:        expires,
			UpdatedAt:        now,
		})
		return err
	})
	if err == nil {
		s.autoRenew.RecordRenewed(v.ID, now)
	}
	return err
}

// WakeCoalescer shares one Resume outcome per sandbox, never a stream ticket.
type WakeCoalescer struct {
	wakes flights[struct{}]
}

func NewWakeCoalescer() *WakeCoalescer {
	return &WakeCoalescer{}
}

func (c *WakeCoalescer) Do(ctx context.Context, sandboxID string, fn func(context.Context) error) error {
	_, err := c.wakes.do(ctx, flightKey{
		key: sandboxID,
	}, flightRequest{
		op: "wake",
	}, func() (struct{}, error) {
		return struct{}{}, fn(ctx)
	})
	return err
}

// AutoRenewTracker tracks committed renewals only. Losing this cache merely
// makes the next eligible access persist its lease immediately.
type AutoRenewTracker struct {
	mu       sync.Mutex
	last     map[string]time.Time
	throttle time.Duration
	clock    func() time.Time
}

func NewAutoRenewTracker(throttle time.Duration, clock func() time.Time) *AutoRenewTracker {
	if clock == nil {
		clock = time.Now
	}
	return &AutoRenewTracker{
		last:     make(map[string]time.Time),
		throttle: throttle,
		clock:    clock,
	}
}

// ShouldRenew bypasses throttling within two intervals of expiration.
func (t *AutoRenewTracker) ShouldRenew(sandboxID string, expiresAt time.Time) bool {
	now := t.clock()
	t.mu.Lock()
	last, ok := t.last[sandboxID]
	t.mu.Unlock()
	return !ok || now.Sub(last) >= t.throttle || expiresAt.Sub(now) <= 2*t.throttle
}

func (t *AutoRenewTracker) RecordRenewed(sandboxID string, renewedAt time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.last[sandboxID] = renewedAt
}

func (t *AutoRenewTracker) Forget(sandboxID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.last, sandboxID)
}
