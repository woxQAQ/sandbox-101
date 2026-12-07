package application

import (
	"context"
	"errors"
	"log/slog"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/syncutil"
)

// Reconciler drives startup convergence and periodic maintenance rounds:
// lease reaping, egress binding reconciliation, tombstone GC, and warm pool refill.
type Reconciler struct {
	app *App
}

func newReconciler(app *App) *Reconciler {
	return &Reconciler{
		app: app,
	}
}

// Startup converges crash-interrupted resources, adopts surviving live VMs,
// and rebinds live dataplane egress portals before serving traffic.
func (r *Reconciler) Startup(ctx context.Context) error {
	if err := r.app.Images.ReconcileStartup(ctx); err != nil {
		return err
	}
	if err := r.app.Sandbox.ReconcileStartup(ctx); err != nil {
		return err
	}
	return r.app.Dataplane.ReconcileBindings()
}

// RunOnce executes one periodic maintenance pass: lease expiry reaping,
// binding reconciliation, tombstone GC, and warm pool refill when not draining.
func (r *Reconciler) RunOnce(ctx context.Context) error {
	if !r.app.Lifetime.Begin() {
		return errs.Fail(syncutil.ErrClosing, "reconciler.run_once")
	}
	defer r.app.Lifetime.End()

	var result error
	if err := r.app.Sandbox.ReapExpired(ctx); err != nil {
		result = errors.Join(result, err)
	}
	if err := r.app.Dataplane.ReconcileBindings(); err != nil {
		result = errors.Join(result, err)
	}
	if err := r.app.GC.RunBackground(ctx); err != nil {
		slog.Warn("silo background gc error", errs.LogAttr(err))
		result = errors.Join(result, err)
	}
	if r.app.Audit != nil {
		if err := r.app.Audit.Prune(); err != nil {
			slog.Warn("silo audit prune error", errs.LogAttr(err))
			result = errors.Join(result, err)
		}
	}
	if !r.app.AdmissionGate.Draining() {
		if err := r.app.Sandbox.MaintainWarmPool(ctx); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}
