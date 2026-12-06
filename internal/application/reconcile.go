package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
)

// Reconciler resumes unfinished workflows through the unified step registry and
// runs periodic recovery, lease, and warm-pool maintenance rounds.
type Reconciler struct {
	app        *App
	operations *workflow.Repository
}

func newReconciler(app *App) *Reconciler {
	return &Reconciler{
		app:        app,
		operations: workflow.NewRepository(app.State.Database()),
	}
}

// Dispatch resumes one retained operation. It applies after admission or
// whenever a caller learns an operation lost its worker, and is safe to repeat.
func (r *Reconciler) Dispatch(operationID string) error {
	if r.app.State.ManualRecovery() {
		return nil
	}
	if branch, err := r.app.Provisioning.DispatchForkBranchRetirement(operationID); branch || err != nil {
		return err
	}
	r.app.Runtime.Dispatcher.Dispatch(operationID)
	return nil
}

// route executes one step routing cycle for operationID directly from its
// unfinished step kinds. It is bound into the shared workflow.Dispatcher.
func (r *Reconciler) route(operationID string) error {
	steps, err := r.operations.ListUnfinishedStepKinds(r.app.Runtime.Dispatcher.Context(), operationID)
	if err != nil {
		return err
	}
	return routeUnfinishedSteps(r.app, operationID, steps)
}

// ResumePending resumes every durably unfinished operation immediately and
// verifies dataplane bindings. It runs once at startup before serving and on
// explicit operator recovery, bypassing retry backoff deadlines.
func (r *Reconciler) ResumePending() error {
	return r.resumeUnfinished(false, time.Time{})
}

func (r *Reconciler) resumeUnfinished(respectBackoff bool, now time.Time) error {
	if r.app.State.ManualRecovery() {
		return nil
	}
	if err := r.recoverWarm(); err != nil {
		return err
	}
	var (
		pending []string
		err     error
	)
	if respectBackoff {
		pending, err = r.operations.ListDueIDsWithUnfinishedSteps(r.app.Runtime.Dispatcher.Context(), now)
	} else {
		pending, err = r.operations.ListIDsWithUnfinishedSteps(r.app.Runtime.Dispatcher.Context())
	}
	if err != nil {
		return err
	}
	for _, operationID := range pending {
		if dispatchErr := r.Dispatch(operationID); dispatchErr != nil {
			err = errors.Join(err, dispatchErr)
		}
	}
	return errors.Join(err, r.app.Dataplane.ReconcileBindings())
}

// recoverWarm admits cleanup for each obsolete refill independently. Its
// durable holder or failed-supply intent remains discoverable until handoff.
func (r *Reconciler) recoverWarm() error {
	ctx := r.app.Runtime.Dispatcher.Context()
	ids, err := r.app.Supply.WarmRetirements(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := r.app.SupplyCleanup.RetireWarmRefill(ctx, id); err != nil {
			slog.Warn("Haven deferred warm cleanup", "refill", id, "error", err)
		}
	}
	return nil
}

// RunOnce executes one periodic round: resume due pending work (honoring
// exponential retry backoff), reap expired leases, and refill the warm pool
// while admission allows. It applies only to the live serving loop, never to a
// store in manual recovery mode.
func (r *Reconciler) RunOnce(ctx context.Context) error {
	if r.app.State.ManualRecovery() {
		return nil
	}
	if !r.app.Lifetime.Begin() {
		return fmt.Errorf("%w: sandbox data admission is closed", errs.ErrConflict)
	}
	defer r.app.Lifetime.End()
	if err := r.resumeUnfinished(true, time.Now().UTC()); err != nil {
		return err
	}
	if err := r.app.Lifecycle.Reap(ctx); err != nil {
		return err
	}
	if r.app.Runtime.AdmissionGate.Draining() {
		return nil
	}
	return r.app.Supply.RefillReady(ctx)
}
