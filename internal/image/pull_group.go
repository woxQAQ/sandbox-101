package image

import (
	"context"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/types"
)

const (
	maxNodePulls   = 4
	acquireTimeout = 15 * time.Minute
)

// The initiating tenant owns the slot. Every caller, including the initiator,
// waits using its own context. The transfer belongs to the service lifetime.
type pullGroup struct {
	mu     sync.Mutex
	active map[string]*activePull
}

type activePull struct {
	tenant  string
	waiters int
	cancel  context.CancelFunc
	done    chan struct{}
	info    types.ImageInfo
	err     error
}

func (s *Service) pullShared(ctx context.Context, tenant, name string, fetch func(context.Context) (types.ImageInfo, error)) (types.ImageInfo, error) {
	if err := ctx.Err(); err != nil {
		return types.ImageInfo{}, errs.Temporary(err, "image.pull.admission")
	}
	g := &s.pulls
	g.mu.Lock()
	call := g.active[name]
	if call != nil && call.waiters == 0 {
		g.mu.Unlock()
		return types.ImageInfo{}, errs.NewTemporary("image.pull.canceling")
	}
	if call == nil {
		var err error
		call, err = s.startPull(tenant, name, fetch)
		if err != nil {
			g.mu.Unlock()
			return types.ImageInfo{}, err
		}
	}
	call.waiters++
	g.mu.Unlock()

	select {
	case <-call.done:
		return call.info, call.err
	case <-ctx.Done():
		g.mu.Lock()
		call.waiters--
		last := call.waiters == 0
		if last {
			call.cancel()
		}
		g.mu.Unlock()
		if last {
			// Do not return the slot or its byte budget before cleanup.
			<-call.done
		}
		return types.ImageInfo{}, errs.Temporary(ctx.Err(), "image.pull.wait")
	}
}

// Every waiter holds a Resolve lifetime slot until it detaches. The last one
// waits for done, including when it cancels the transfer. Requires pulls.mu.
func (s *Service) startPull(tenant, name string, fetch func(context.Context) (types.ImageInfo, error)) (*activePull, error) {
	g := &s.pulls
	if len(g.active) >= maxNodePulls {
		return nil, errs.Fail(ErrCapacityExhausted, "image.pull.node_limit")
	}
	for _, active := range g.active {
		if active.tenant == tenant {
			return nil, errs.Fail(ErrCapacityExhausted, "image.pull.tenant_limit")
		}
	}
	if g.active == nil {
		g.active = make(map[string]*activePull)
	}
	ctx, cancel := context.WithTimeout(s.lifetime.Context(), acquireTimeout)
	call := &activePull{
		tenant: tenant,
		done:   make(chan struct{}),
		cancel: cancel,
	}
	g.active[name] = call
	go func() {
		defer func() {
			g.mu.Lock()
			delete(g.active, name)
			close(call.done)
			g.mu.Unlock()
		}()
		defer cancel()
		call.info, call.err = fetch(ctx)
	}()
	return call, nil
}
