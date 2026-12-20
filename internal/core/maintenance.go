package core

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// ReconcileExpiredSandboxes scans the full set because paused sandboxes may
// remain expired indefinitely and would otherwise starve later leases.
func (s *Service) ReconcileExpiredSandboxes(ctx context.Context) error {
	now := s.cfg.Clock()
	var expired []store.SandboxRecord
	if err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		expired, err = r.ListExpiredSandboxes(now, -1)
		return err
	}); err != nil {
		return err
	}
	var failures error
	for _, row := range expired {
		if err := ctx.Err(); err != nil {
			return errors.Join(failures, err)
		}
		if err := s.expireSandbox(ctx, row.Sandbox.Namespace, row.Sandbox.ID); err != nil {
			failures = errors.Join(failures, err)
		}
	}
	return failures
}

func (s *Service) expireSandbox(ctx context.Context, namespace, id string) error {
	unlock, err := s.locks.Acquire(ctx, id)
	if err != nil {
		return err
	}
	defer unlock()
	// A renewal or lifecycle transition may have won the lock after the scan.
	box, err := s.sandboxRecord(ctx, namespace, id)
	if err != nil {
		return err
	}
	v := box.Sandbox
	if s.cfg.Clock().Before(v.ExpiresAt) || v.State == types.SandboxStateDestroyed || v.State == types.SandboxStateCreating {
		return nil
	}
	if box.PendingOp != store.PendingOpNone && v.State != types.SandboxStateFailed {
		return nil
	}
	e := &IdempotencyExecution{}
	if v.State == types.SandboxStateFailed || v.Lifecycle.OnExpire == types.ExpireActionDestroy {
		_, err = s.destroy(ctx, box, e)
	} else if v.State == types.SandboxStateRunning {
		_, err = s.pause(ctx, box, e)
	}
	return err
}

type releaseRetries struct {
	mu      sync.Mutex
	pending map[string]releaseRetry
}

type releaseRetry struct {
	next  time.Time
	delay time.Duration
}

// RetryReleasingInstances returns the number still stuck after this pass.
// Retry deadlines are local to the daemon. UpdatedAt remains the time the
// instance entered releasing, including across restarts and failed attempts.
func (s *Service) RetryReleasingInstances(ctx context.Context) (int, error) {
	s.retries.mu.Lock()
	defer s.retries.mu.Unlock()
	var rows []store.InstanceRecord
	if err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		rows, err = r.ListReleasingInstances(-1)
		return err
	}); err != nil {
		return 0, err
	}
	// Foreground teardown can also finish a release between passes.
	pending := make(map[string]releaseRetry)
	var failures error
	var stuck int
	for _, inst := range rows {
		if err := ctx.Err(); err != nil {
			return stuck, errors.Join(failures, err)
		}
		retry := s.retries.pending[inst.ID]
		if !s.cfg.Clock().Before(retry.next) {
			attempt, cancel := context.WithTimeout(ctx, s.cfg.StandbyPreemptTimeout)
			err := s.TeardownReleasingInstance(attempt, inst)
			cancel()
			if err == nil {
				continue
			}
			if !errors.Is(err, runtime.ErrReleaseBlocked) && !errors.Is(err, context.DeadlineExceeded) {
				failures = errors.Join(failures, err)
			}
			retry.delay = min(time.Minute, max(time.Second, 2*retry.delay))
			retry.next = s.cfg.Clock().Add(retry.delay)
		}
		pending[inst.ID] = retry
		if s.cfg.Clock().Sub(inst.UpdatedAt) >= s.cfg.StuckReleasingAge {
			stuck++
		}
	}
	s.retries.pending = pending
	return stuck, errors.Join(failures, ctx.Err())
}
