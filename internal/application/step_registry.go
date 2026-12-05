package application

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/gc"
	image "github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/workflow"
)

// proofLoader validates one frozen workflow with the same loader used at
// execution time.
type proofLoader func(ctx context.Context, db store.TransactionalDB, operationID string) error

// stepSpec pairs a canonical step key's read-only startup proof validator with
// its runtime resume handler so validation and routing cannot drift apart.
type stepSpec struct {
	// priority controls dispatch order when an operation holds multiple
	// unfinished steps: 0 runs pre-primary cleanup (direct_retirement), 1 runs
	// primary workflow steps.
	priority int
	validate proofLoader
	resume   func(app *App, operationID string) (bool, error)
}

func loadStep[T any](load func(context.Context, store.DBTX, string) (T, error)) proofLoader {
	return func(ctx context.Context, db store.TransactionalDB, operationID string) error {
		_, err := load(ctx, db, operationID)
		return err
	}
}

func loadStepTx[T any](load func(context.Context, store.TransactionalDB, string) (T, error)) proofLoader {
	return func(ctx context.Context, db store.TransactionalDB, operationID string) error {
		_, err := load(ctx, db, operationID)
		return err
	}
}

func validateStep(check func(context.Context, store.DBTX, string) error) proofLoader {
	return func(ctx context.Context, db store.TransactionalDB, operationID string) error {
		return check(ctx, db, operationID)
	}
}

// canonicalStepSpecs is the single registry of keyed durable steps. Every entry
// declares both startup proof validation and runtime resume routing.
var canonicalStepSpecs = map[string]stepSpec{
	"direct_retirement": {
		priority: 0,
		validate: loadStep(machine.LoadDirectRetirement),
		resume: func(app *App, id string) (bool, error) {
			return app.DirectPolicies.ResumePendingRetirement(app.Lifetime.Context(), id)
		},
	},
	"capture": {
		priority: 1,
		validate: loadStepTx(machine.LoadCapture),
		resume: func(app *App, id string) (bool, error) {
			return app.Captures.Resume(id)
		},
	},
	"lifecycle": {
		priority: 1,
		validate: loadStep(sandbox.LoadLifecycleStep),
		resume: func(app *App, id string) (bool, error) {
			return app.Lifecycle.Resume(id)
		},
	},
	"supply": {
		priority: 1,
		validate: loadStep(supply.LoadSupply),
		resume: func(app *App, id string) (bool, error) {
			return app.Supply.Resume(id)
		},
	},
	"fork_group": {
		priority: 1,
		validate: loadStepTx(sandbox.LoadFork),
		resume: func(app *App, id string) (bool, error) {
			return app.Forks.Resume(id)
		},
	},
	"warm_claim": {
		priority: 1,
		validate: loadStepTx(supply.LoadWarmClaim),
		resume: func(app *App, id string) (bool, error) {
			return app.WarmClaims.Resume(id)
		},
	},
	"supply_cleanup": {
		priority: 1,
		validate: loadStep(supply.LoadSupplyCleanup),
		resume: func(app *App, id string) (bool, error) {
			return app.SupplyCleanup.Resume(id)
		},
	},
	"image_import": {
		priority: 1,
		validate: image.ValidateImageImport,
		resume: func(app *App, id string) (bool, error) {
			return app.Images.Resume(id)
		},
	},
	"image_cleanup": {
		priority: 1,
		validate: image.ValidateImageCleanup,
		resume: func(app *App, id string) (bool, error) {
			return app.Images.Resume(id)
		},
	},
	"gc": {
		priority: 1,
		validate: loadStepTx(gc.Load),
		resume: func(app *App, id string) (bool, error) {
			return app.GC.Resume(id)
		},
	},
	"stop": {
		priority: 1,
		validate: loadStep(sandbox.LoadStop),
		resume: func(app *App, id string) (bool, error) {
			return app.Stops.Resume(id)
		},
	},
	"discard": {
		priority: 1,
		validate: loadStep(sandbox.LoadDiscard),
		resume: func(app *App, id string) (bool, error) {
			return app.VMReclamation.ResumeDiscard(id)
		},
	},
	"capture_discard": {
		priority: 1,
		validate: validateStep(sandbox.ValidateCaptureDiscard),
		resume: func(app *App, id string) (bool, error) {
			return app.CaptureDiscard.Resume(id)
		},
	},
	"capture_cleanup": {
		priority: 1,
		validate: validateStep(sandbox.ValidateCaptureCleanup),
		resume: func(app *App, id string) (bool, error) {
			return app.CaptureCleanup.Resume(id)
		},
	},
	"snapshot_delete": {
		priority: 1,
		validate: validateStep(machine.ValidateSnapshotDelete),
		resume: func(app *App, id string) (bool, error) {
			return app.SnapshotDeletion.Resume(id)
		},
	},
}

// StoreValidation supplies the read-only proof checks for store entrypoints.
func StoreValidation() store.Validation {
	return store.Validation{
		Publications: func(ctx context.Context, database *sql.DB) error {
			return workflow.ValidateHistory(ctx, database)
		},
		Workflows: validateWorkflows,
	}
}

func validateWorkflows(ctx context.Context, database *sql.DB, origin store.Origin) error {
	if err := sandbox.ValidatePendingForkLinks(ctx, database); err != nil {
		return err
	}
	entries, err := workflow.New(database).RecoverySteps(ctx)
	if err != nil {
		return err
	}
	for _, item := range entries {
		hash := sha256.Sum256(item.Input)
		if item.Action != "resource_link" && item.Key != "warm_claim" && (hex.EncodeToString(hash[:]) != item.Hash || !json.Valid(item.Input)) {
			return fmt.Errorf("invalid durable step encoding: %s/%s", item.OperationID, item.Key)
		}
		if err := validateWorkflowProof(ctx, database, origin, item); err != nil {
			return fmt.Errorf("durable step %s/%s requires recovery: %w", item.OperationID, item.Key, err)
		}
	}
	return nil
}

// validateWorkflowProof decodes each frozen workflow using the same loaders as
// execution. Startup receives a read-only probe, never a partial App.
func validateWorkflowProof(ctx context.Context, database store.TransactionalDB, origin store.Origin, item workflow.Step) error {
	switch {
	case item.Key == "resource":
		step, err := machine.LoadResourceStep(ctx, database, item.OperationID)
		if err != nil {
			return err
		}
		if !origin.ManualRecovery {
			return machine.ValidateResourceStep(origin.Directory, step)
		}
		return nil
	case item.Action == "activate":
		var input sandbox.ActivationInput
		if err := json.Unmarshal(item.Input, &input); err != nil {
			return err
		}
		if item.Key != sandbox.ActivationKey(input.Attempt) || input.ResourceHash == "" || input.ExpectedInstance == "" {
			return fmt.Errorf("activation original resource identity incomplete")
		}
		return nil
	case item.Action == "resource_link":
		if !strings.HasPrefix(item.Key, "link:") {
			return fmt.Errorf("resource link key invalid")
		}
		_, _, err := machine.LoadChildOperation(ctx, database, item.OperationID, strings.TrimPrefix(item.Key, "link:"))
		return err
	case item.Key == "configuration" && item.Action == "configure_paused",
		item.Key == "lease" && item.Action == "renew",
		item.Key == "checkpoint_delete" && item.Action == "checkpoint_delete":
		return nil
	}
	spec, ok := canonicalStepSpecs[item.Key]
	if !ok {
		return fmt.Errorf("unsupported control step kind")
	}
	return spec.validate(ctx, database, item.OperationID)
}

func routeUnfinishedSteps(app *App, operationID string, steps []workflow.StepKind) error {
	if len(steps) == 0 {
		return nil
	}
	for priority := range 2 {
		for _, step := range steps {
			spec, ok := canonicalStepSpecs[step.Key]
			if !ok || spec.priority != priority {
				continue
			}
			if handled, err := spec.resume(app, operationID); handled || err != nil {
				return err
			}
		}
	}
	for _, step := range steps {
		if step.Key != "resource" {
			continue
		}
		if step.Action == "release" {
			if handled, err := app.VMReclamation.ResumeRelease(operationID); handled || err != nil {
				return err
			}
		}
		return app.Provisioning.Resume(operationID)
	}
	for _, step := range steps {
		if step.Action != "activate" {
			continue
		}
		if handled, err := app.Activations.Resume(operationID); handled || err != nil {
			return err
		}
		return app.Provisioning.Resume(operationID)
	}
	return fmt.Errorf("%w: operation %s has unhandled unfinished step %s/%s", errs.ErrManualRecovery, operationID, steps[0].Key, steps[0].Action)
}
