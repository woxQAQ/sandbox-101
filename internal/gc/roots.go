package gc

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"

	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

type restoreHostCheck struct {
	source  machine.SnapshotSource
	failure types.GCItem
}

func (materials inventoryMaterials) verifyRestoreHosts(proofs machine.SnapshotProofs, report *types.GCReport) {
	for _, check := range materials.restoreChecks {
		if err := proofs.CheckRestoreHostCompatibility(check.source); err != nil {
			report.Blocked = true
			report.Deferred = append(report.Deferred, check.failure)
		}
	}
}

// graphFence checks normalized roots before any collector can be admitted.
// Unknown relationships are retained instead of being treated as absent users.
func (c *Collector) graphFence(ctx context.Context, tx *sql.Tx, materials *inventoryMaterials) ([]types.GCItem, error) {
	checkRestore := func(step machine.ResourceStep, failure types.GCItem) error {
		if err := c.proofs.RestoreRelationMetadataInTx(ctx, tx, step); err != nil {
			return err
		}
		materials.restoreChecks = append(materials.restoreChecks, restoreHostCheck{
			source:  *step.Input.Restore,
			failure: failure,
		})
		return nil
	}
	var deferred []types.GCItem
	invalid, err := store.HasForeignKeyViolations(ctx, tx)
	if err != nil {
		return nil, err
	}
	if invalid {
		deferred = append(deferred, types.GCItem{
			Kind:   "metadata",
			Reason: "dangling normalized root reference",
		})
	}
	leases, err := machine.SourceLeases(ctx, tx)
	if err != nil {
		return nil, err
	}
	for _, lease := range leases {
		failure := types.GCItem{
			Kind:   "source_lease",
			ID:     lease.OperationID,
			Reason: "source lease lacks matching immutable dependency",
		}
		var proofErr error
		switch lease.StepKey {
		case "resource":
			source, lookup := machine.LoadResourceStepInTx(ctx, tx, lease.OperationID)
			proofErr = lookup
			if proofErr == nil {
				if source.Input.Restore == nil || source.Input.Restore.Snapshot.ID != lease.SnapshotID || source.State.BackingReady {
					proofErr = fmt.Errorf("source lease original step mismatch")
				} else {
					proofErr = checkRestore(source, failure)
				}
			}
		case "warm_claim":
			source, lookup := supply.LoadWarmClaimInTx(ctx, tx, lease.OperationID)
			proofErr = lookup
			if proofErr == nil && source.Input.RestoreSource.Snapshot.ID != lease.SnapshotID {
				proofErr = fmt.Errorf("warm source lease mismatch")
			}
		case "fork_group":
			group, lookup := sandbox.LoadForkInTx(ctx, tx, lease.OperationID)
			proofErr = lookup
			if proofErr == nil && (workflow.IsTerminal(group.Status) || group.State.Snapshot == nil || group.State.Snapshot.Snapshot.ID != lease.SnapshotID) {
				proofErr = fmt.Errorf("fork source lease mismatch")
			}
		case "lifecycle":
			source, lookup := sandbox.LoadLifecycleStep(ctx, tx, lease.OperationID)
			proofErr = lookup
			if proofErr == nil && (source.Input.Rollback == nil || source.Input.Command.Action != "rollback" || source.Input.Rollback.Checkpoint.SnapshotID != lease.SnapshotID) {
				proofErr = fmt.Errorf("rollback source lease mismatch")
			}
		default:
			proofErr = fmt.Errorf("unknown source lease purpose")
		}
		if proofErr != nil {
			deferred = append(deferred, failure)
		}
	}
	versions, err := machine.VersionRoots(ctx, tx)
	if err != nil {
		return nil, err
	}
	knownBackings := map[string]bool{}
	for _, id := range versions {
		source, lookup := machine.LoadResourceStepInTx(ctx, tx, id)
		if lookup != nil {
			deferred = append(deferred, types.GCItem{
				Kind:   "version",
				ID:     id,
				Reason: "resource version lacks original step",
			})
			continue
		}
		if !source.State.BackingReady {
			continue
		}
		if source.Input.Restore == nil {
			deferred = append(deferred, types.GCItem{
				Kind:   "backing",
				ID:     id,
				Reason: "backing lacks original source",
			})
			continue
		}
		path := filepath.Join(source.Input.Resource.RestoreDir, "memory-ranges")
		if knownBackings[path] {
			deferred = append(deferred, types.GCItem{
				Kind:   "backing",
				ID:     id,
				Reason: "ambiguous physical backing root",
			})
		}
		knownBackings[path] = true
		failure := types.GCItem{
			Kind:   "backing",
			ID:     id,
			Reason: "backing responsibility or original material proof inconsistent",
		}
		if err := checkRestore(source, failure); err != nil {
			deferred = append(deferred, failure)
		}
	}
	paths, err := machine.BackingRoots(ctx, tx)
	if err != nil {
		return nil, err
	}
	for _, path := range paths {
		if !knownBackings[path] {
			deferred = append(deferred, types.GCItem{
				Kind:   "backing",
				ID:     path,
				Reason: "physical backing lacks known resource generation",
			})
		}
	}
	return deferred, ctx.Err()
}
