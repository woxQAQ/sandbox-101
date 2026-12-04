package recovery

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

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

// loadStep adapts a typed step loader into a proofLoader.
func loadStep[T any](load func(context.Context, store.DBTX, string) (T, error)) proofLoader {
	return func(ctx context.Context, db store.TransactionalDB, operationID string) error {
		_, err := load(ctx, db, operationID)
		return err
	}
}

// loadStepTx adapts a loader that requires the transactional handle.
func loadStepTx[T any](load func(context.Context, store.TransactionalDB, string) (T, error)) proofLoader {
	return func(ctx context.Context, db store.TransactionalDB, operationID string) error {
		_, err := load(ctx, db, operationID)
		return err
	}
}

// validate adapts an error-only validator into a proofLoader.
func validate(check func(context.Context, store.DBTX, string) error) proofLoader {
	return func(ctx context.Context, db store.TransactionalDB, operationID string) error {
		return check(ctx, db, operationID)
	}
}

// proofLoaders registers one loader per step key. Adding a step kind requires
// exactly one entry here; an unregistered key is rejected rather than skipped.
var proofLoaders = map[string]proofLoader{
	"capture":           loadStepTx(machine.LoadCapture),
	"lifecycle":         loadStep(sandbox.LoadLifecycleStep),
	"supply":            loadStep(supply.LoadSupply),
	"fork_group":        loadStepTx(sandbox.LoadFork),
	"warm_claim":        loadStepTx(supply.LoadWarmClaim),
	"supply_cleanup":    loadStep(supply.LoadSupplyCleanup),
	"image_import":      image.ValidateImageImport,
	"image_cleanup":     image.ValidateImageCleanup,
	"direct_retirement": loadStep(machine.LoadDirectRetirement),
	"gc":                loadStepTx(gc.Load),
	"stop":              loadStep(sandbox.LoadStop),
	"discard":           loadStep(sandbox.LoadDiscard),
	"capture_discard":   validate(sandbox.ValidateCaptureDiscard),
	"capture_cleanup":   validate(sandbox.ValidateCaptureCleanup),
	"snapshot_delete":   validate(machine.ValidateSnapshotDelete),
}

// StepKeys returns the sorted list of canonical step keys validated by recovery.
// Application tests assert this matches the reconcile router table.
func StepKeys() []string {
	keys := make([]string, 0, len(proofLoaders))
	for k := range proofLoaders {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// validateWorkflowProof decodes each frozen workflow using the same loaders as
// execution. Startup receives a read-only probe, never a partial Service.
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
	loader, ok := proofLoaders[item.Key]
	if !ok {
		return fmt.Errorf("unsupported control step kind")
	}
	return loader(ctx, database, item.OperationID)
}
