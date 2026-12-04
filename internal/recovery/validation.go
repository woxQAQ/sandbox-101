package recovery

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// Validation supplies the read-only proof checks for store entrypoints.
func Validation() store.Validation {
	return store.Validation{
		Publications: validatePublications,
		Workflows:    validateWorkflows,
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

func validatePublications(ctx context.Context, database *sql.DB) error {
	return workflow.ValidateHistory(ctx, database)
}
