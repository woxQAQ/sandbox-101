package dataplane

import (
	"context"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/types"
)

// ensureResume serializes transparent auto-resume of a paused sandbox without
// holding the sandbox lifecycle lock across Resume.
func (p *Plane) ensureResume(ctx context.Context, principal auth.Principal, id string) error {
	unlock := p.wakeupLocks.Lock(id)
	defer unlock()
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
	_, err = p.sandbox.Resume(ctx, auth.Principal{
		TenantID: view.TenantID,
	}, "", id)
	return err
}
