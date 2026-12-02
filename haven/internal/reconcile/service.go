// Package reconcile schedules recovery and periodic rounds through normal
// durable admissions. It shares worker custody and never owns resource effects.
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/woxQAQ/haven/dataplane"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/sandbox"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

// ResumeWorkflow selects a frozen workflow and resumes it under its own guards.
// The ordered routing list contains method values bound to actual services.
type ResumeWorkflow func(string) (bool, error)

type Dependencies struct {
	Lifetime      *execution.Lifetime
	Workers       *execution.Workers
	Availability  *execution.Availability
	Lifecycle     *sandbox.Lifecycle
	Supply        *supply.Supply
	SupplyCleanup *supply.SupplyCleanup
	Dataplane     *dataplane.Plane
	Provisioning  *sandbox.Provisioner
}

// Coordinator resumes unfinished workflows and runs periodic recovery, lease
// and warm-pool rounds. It shares worker custody and never owns resource effects.
type Coordinator struct {
	operations     *operation.Repository
	manualRecovery bool
	lifetime       *execution.Lifetime
	workers        *execution.Workers
	routes         []ResumeWorkflow
	availability   *execution.Availability
	lifecycle      *sandbox.Lifecycle
	supply         *supply.Supply
	supplyCleanup  *supply.SupplyCleanup
	plane          *dataplane.Plane
	provisioning   *sandbox.Provisioner
}

func New(state *store.State, dependencies Dependencies, routes []ResumeWorkflow) *Coordinator {
	return &Coordinator{
		operations:     operation.New(state.Database()),
		manualRecovery: state.ManualRecovery(),
		lifetime:       dependencies.Lifetime,
		workers:        dependencies.Workers,
		routes:         slices.Clone(routes),
		availability:   dependencies.Availability,
		lifecycle:      dependencies.Lifecycle,
		supply:         dependencies.Supply,
		supplyCleanup:  dependencies.SupplyCleanup,
		plane:          dependencies.Dataplane,
		provisioning:   dependencies.Provisioning,
	}
}

// Dispatch resumes one retained operation. It applies after admission or
// whenever a caller learns an operation lost its worker, and is safe to repeat.
func (c *Coordinator) Dispatch(operationID string) error {
	if c.manualRecovery {
		return nil
	}
	if branch, err := c.provisioning.DispatchForkBranchRetirement(operationID); branch || err != nil {
		return err
	}
	c.workers.Start(operationID, func() error {
		for _, resume := range c.routes {
			if handled, err := resume(operationID); handled || err != nil {
				return err
			}
		}
		return c.provisioning.Resume(operationID)
	})
	return nil
}

// ResumePending resumes every durably unfinished operation and verifies
// dataplane bindings. It runs once at startup before serving, and again inside
// each periodic round. It reads only retained steps; resource directories never
// establish ownership and another operation service cannot supply missing receipts.
func (c *Coordinator) ResumePending() error {
	if c.manualRecovery {
		return nil
	}
	if err := c.recoverWarm(); err != nil {
		return err
	}
	pending, err := c.operations.ListIDsWithUnfinishedSteps(c.workers.Context())
	if err != nil {
		return err
	}
	for _, operationID := range pending {
		if dispatchErr := c.Dispatch(operationID); dispatchErr != nil {
			err = errors.Join(err, dispatchErr)
		}
	}
	return errors.Join(err, c.plane.ReconcileBindings())
}

// recoverWarm admits cleanup for each obsolete refill independently. Its
// durable holder or failed-supply intent remains discoverable until handoff.
func (c *Coordinator) recoverWarm() error {
	ctx := c.workers.Context()
	ids, err := c.supply.WarmRetirements(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := c.supplyCleanup.RetireWarmRefill(ctx, id); err != nil {
			slog.Warn("Haven deferred warm cleanup", "refill", id, "error", err)
		}
	}
	return nil
}

// RunOnce executes one periodic round: resume pending work, reap expired
// leases, and refill the warm pool while admission allows. It applies only to
// the live serving loop, never to a store in manual recovery mode.
func (c *Coordinator) RunOnce(ctx context.Context) error {
	if c.manualRecovery {
		return nil
	}
	if !c.lifetime.Begin() {
		return fmt.Errorf("%w: sandbox data admission is closed", errs.ErrConflict)
	}
	defer c.lifetime.End()
	if err := c.ResumePending(); err != nil {
		return err
	}
	if err := c.lifecycle.Reap(ctx); err != nil {
		return err
	}
	if c.availability.IsDraining() {
		return nil
	}
	return c.supply.RefillReady(ctx)
}
