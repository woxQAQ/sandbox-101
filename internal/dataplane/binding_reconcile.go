package dataplane

import (
	"context"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/types"
)

// ReconcileBindings keeps an already published none policy free of residual
// proxies and rebinds running sandboxes after a daemon restart without renewing
// their saved lease deadlines.
func (p *Plane) ReconcileBindings() error {
	subjects, err := sandbox.RunningSubjects(p.ctx, p.store.Database)
	if err != nil {
		return err
	}
	for _, subject := range subjects {
		id, tenant := subject.ID, subject.TenantID
		unlock := p.sandboxConfigLocks.TryLock(id)
		if unlock == nil {
			continue
		}
		settings, configRev, lookup := sandbox.LoadSettings(p.ctx, p.store.Database, id)
		if lookup == nil {
			if fenceErr := p.catalog.RequireUnfenced(p.ctx, id); fenceErr != nil && settings.FenceReason != sandbox.FenceReasonRebindInProgress {
				unlock()
				continue
			}
		}
		if lookup == nil && p.shouldRevokeBinding(settings, time.Now()) {
			lookup = p.revokeEgress(id)
		}
		rebind := lookup == nil &&
			(settings.ActiveEpoch != p.epoch || settings.FenceReason == sandbox.FenceReasonRebindInProgress) &&
			time.Now().Before(settings.Deadline) &&
			p.guest != nil
		unlock()
		if rebind {
			bindingCtx, cancel := context.WithTimeout(p.ctx, 10*time.Second)
			_, lookup = p.sandbox.Rebind(bindingCtx, auth.Principal{
				TenantID: tenant,
			}, id, configRev)
			cancel()
		}
		if lookup != nil {
			slog.Warn("silo background binding reconciliation failed", "sandbox", id, errs.LogAttr(lookup))
			p.recordBindingError(id, lookup)
		}
	}
	return nil
}

func (p *Plane) shouldRevokeBinding(settings sandbox.Settings, now time.Time) bool {
	if settings.Policy.Mode == types.PolicyModeNone || !now.Before(settings.Deadline) {
		return true
	}
	return len(settings.Secrets) > 0 && settings.ActiveEpoch != p.epoch
}

// BindingError reports the last retained background binding-maintenance error
// observed for sandboxID. Successful maintenance passes do not erase it.
func (p *Plane) BindingError(sandboxID string) error {
	p.bindingErrorsMu.Lock()
	defer p.bindingErrorsMu.Unlock()
	return p.bindingErrors[sandboxID]
}

func (p *Plane) recordBindingError(sandboxID string, err error) {
	p.bindingErrorsMu.Lock()
	defer p.bindingErrorsMu.Unlock()
	p.bindingErrors[sandboxID] = err
}
