package dataplane

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/types"
)

// DefaultAutoResumeTimeout bounds the detached Resume executed on behalf of
// concurrent dataplane traffic waking a paused sandbox.
const DefaultAutoResumeTimeout = 90 * time.Second

// ensureResume deduplicates transparent auto-resume of a paused sandbox in a
// singleflight group without holding the sandbox lifecycle lock across Resume.
// The underlying Resume runs on a bounded timeout context derived from the
// daemon lifetime so a caller cancellation cannot abort recovery for peer or
// subsequent requests, while each caller bounds its own wait via ctx.
func (p *Plane) ensureResume(ctx context.Context, principal auth.Principal, id string) error {
	if err := ctx.Err(); err != nil {
		return errs.Temporary(err, "dataplane.auto_resume.wait", slog.String("sandbox", id))
	}
	view, err := p.catalog.Get(ctx, principal, id)
	if err != nil {
		return err
	}
	if view.State != types.StatePaused {
		return nil
	}
	if err = p.catalog.RequireUnfenced(ctx, id); err != nil {
		return err
	}
	owner := auth.Principal{
		TenantID: view.TenantID,
	}
	resultCh := p.wakeups.DoChan(id, func() (any, error) {
		return nil, p.runAutoResume(owner, id)
	})
	select {
	case res := <-resultCh:
		return res.Err
	case <-ctx.Done():
		return errs.Temporary(ctx.Err(), "dataplane.auto_resume.wait", slog.String("sandbox", id))
	}
}

func (p *Plane) runAutoResume(owner auth.Principal, id string) error {
	if !p.lifetime.Begin() {
		return errs.Fail(syncx.ErrClosing, "dataplane.auto_resume", slog.String("sandbox", id))
	}
	defer p.lifetime.End()

	timeout := p.autoResumeTimeout
	if timeout <= 0 {
		timeout = DefaultAutoResumeTimeout
	}
	resumeCtx, cancel := context.WithTimeout(p.lifetime.Context(), timeout)
	defer cancel()

	view, err := p.catalog.Get(resumeCtx, owner, id)
	if err != nil {
		return err
	}
	if view.State != types.StatePaused {
		return nil
	}
	if err = p.catalog.RequireUnfenced(resumeCtx, id); err != nil {
		return err
	}
	_, err = p.sandbox.Resume(resumeCtx, owner, "", id)
	if errors.Is(err, sandbox.ErrConflict) {
		current, getErr := p.catalog.Get(resumeCtx, owner, id)
		if getErr == nil && current.State == types.StateRunning && !current.Fenced {
			return nil
		}
	}
	return err
}
