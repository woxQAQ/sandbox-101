package dataplane

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// ReconcileBindings keeps an already published none policy free of residual
// proxies and rebinds a restart without renewing its saved lease.
func (p *Plane) ReconcileBindings() error {
	if p.store.ManualRecovery {
		return nil
	}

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
		settings, lookup := sandbox.LoadSettings(p.ctx, p.store.Database, id)
		if lookup == nil {
			_, fenceErr := sandbox.LifecycleFence(p.ctx, p.store.Database, id)
			if fenceErr == nil {
				unlock()
				continue
			}
			if !errors.Is(fenceErr, sql.ErrNoRows) {
				lookup = fenceErr
			}
		}
		if lookup == nil && (settings.Policy.Mode == "none" || (len(settings.Secrets) > 0 && settings.ActiveEpoch != p.epoch) || !time.Now().Before(settings.Deadline)) {
			lookup = p.activations.RevokeEgressBinding(id)
		}
		rebind := lookup == nil && settings.ActiveEpoch != p.epoch && time.Now().Before(settings.Deadline) && p.opts.Guest != nil
		unlock()
		if rebind {
			bindingCtx, cancel := context.WithTimeout(p.ctx, 10*time.Second)
			_, lookup = p.waitRestartBinding(bindingCtx, types.Sandbox{
				ID:       id,
				TenantID: tenant,
			}, settings)
			cancel()
		}
		if lookup != nil {
			p.recordBindingError(id, lookup)
		}
	}
	return nil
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

func (p *Plane) waitRestartBinding(ctx context.Context, view types.Sandbox, settings sandbox.Settings) (workflow.State, error) {
	accepted, err := p.sandboxes.AdmitConfigure(ctx, auth.Principal{
		TenantID: view.TenantID,
	}, "rebind:"+p.epoch+":"+view.ID+":"+settings.Generation, workflow.Intent{
		Action:             "configure",
		SandboxID:          view.ID,
		ObservedGeneration: settings.Generation,
		Env:                maps.Clone(settings.Env),
		Policy:             settings.Policy,
		CredentialsVersion: settings.CredentialsVersion,
	})
	if err != nil {
		return accepted, err
	}
	return p.operationMonitor.Wait(ctx, auth.Principal{
		TenantID: view.TenantID,
	}, accepted.ID)
}
