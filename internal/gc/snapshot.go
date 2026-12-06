package gc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/gc/internal/dbgen"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func (c *Collector) inventorySnapshots(ctx context.Context, tx *sql.Tx, report *types.GCReport) error {
	roots, err := c.proofs.SnapshotRootsInTx(ctx, tx)
	if err != nil {
		return err
	}
	for _, root := range roots {
		report.Roots = append(report.Roots, types.GCRoot{
			Kind: "snapshot",
			ID:   root.ID,
			Path: root.Directory,
		})
		if root.Published || root.Deleting {
			continue
		}
		item := types.GCItem{
			Kind: "snapshot",
			ID:   root.ID,
		}
		if root.Capture == nil {
			item.Reason = "capture has no settled publication"
			report.Deferred = append(report.Deferred, item)
			continue
		}
		eligible, reason, err := snapshotCandidate(ctx, tx, *root.Capture)
		if err != nil {
			return err
		}
		if eligible {
			item.TenantID = root.Capture.Snapshot.TenantID
			item.Proof = root.Hash
			report.Candidates = append(report.Candidates, item)
		} else if reason != "" {
			item.Reason = reason
			report.Deferred = append(report.Deferred, item)
		}
	}
	return nil
}

func snapshotCandidate(ctx context.Context, tx *sql.Tx, source machine.SnapshotSource) (bool, string, error) {
	queries := dbgen.New(tx)
	entries, err := queries.ListCaptureLinks(ctx, sql.NullString{
		String: source.CaptureOperation,
		Valid:  true,
	})
	if err != nil {
		return false, "", err
	}
	if len(entries) == 0 {
		return false, "", nil
	}
	if len(entries) != 1 {
		return false, "", fmt.Errorf("snapshot has ambiguous control publication")
	}
	parentID := entries[0]
	childOp, status, err := machine.LoadChildOperationInTx(ctx, tx, parentID, "capture")
	if err != nil {
		return false, "", err
	}
	if childOp.ID != source.CaptureOperation || childOp.Kind != "capture" || childOp.Candidate != source.Snapshot.ID {
		return false, "", fmt.Errorf("snapshot control link identity changed")
	}
	reason, err := snapshotOwnerHold(ctx, tx, parentID, source)
	if err != nil || reason != "" {
		return false, reason, err
	}
	if status != "succeeded" {
		return false, "owning capture link remains unresolved", nil
	}
	leases, err := machine.CountSnapshotSourceLeases(ctx, tx, source.Snapshot.ID)
	if err != nil {
		return false, "", err
	}
	if leases != 0 {
		return false, "source lease retained", nil
	}
	references, err := queries.CountActiveSnapshotReferences(ctx, source.Snapshot.ID)
	if err != nil {
		return false, "", err
	}
	if references != 0 {
		return false, "active or unresolved snapshot use retained", nil
	}
	raw, err := queries.GetCleanupKindStatus(ctx, dbgen.GetCleanupKindStatusParams{
		ID:           "capture:" + source.CaptureOperation,
		OperationID:  source.CaptureOperation,
		ResourceKind: "capture",
	})
	if err != nil {
		return false, "", err
	}
	if raw != "done" {
		return false, "raw capture cleanup not retired", nil
	}
	return true, "", nil
}

func snapshotOwnerHold(ctx context.Context, tx *sql.Tx, parentID string, source machine.SnapshotSource) (string, error) {
	parent, err := workflow.NewRepositoryInTx(tx).LoadProjectionSource(ctx, parentID)
	if err != nil {
		return "", err
	}
	const unresolved = "owning control workflow remains unresolved"
	switch parent.Request.Action {
	case "fork":
		group, err := sandbox.LoadForkInTx(ctx, tx, parentID)
		if errors.Is(err, sql.ErrNoRows) {
			return "", fmt.Errorf("%w: fork capture lacks its parent group", errs.ErrManualRecovery)
		}
		if err != nil {
			return "", err
		}
		if group.Input.Source == nil || group.Input.OwnerTenantID != source.Snapshot.TenantID || parent.ScopeKind != "tenant" || group.Input.RequestTenantID != parent.ScopeID || parent.Result.SnapshotID != source.Snapshot.ID {
			return "", fmt.Errorf("%w: capture is not owned by this running fork", errs.ErrManualRecovery)
		}
		if group.State.Phase != "admitted" && !reflect.DeepEqual(group.State.Snapshot, &source) {
			return "", fmt.Errorf("%w: fork publication differs from capture catalog", errs.ErrManualRecovery)
		}
		if !workflow.IsTerminal(group.Status) {
			return unresolved, nil
		}
		complete := group.Status == "succeeded" && group.State.Phase == "complete"
		compensated := group.Status == "failed" && group.State.Phase == "failed"
		if parent.Status != group.Status || (!complete && !compensated) {
			return "", fmt.Errorf("%w: fork terminal result differs from its group", errs.ErrManualRecovery)
		}
		backings, err := machine.SnapshotBackingHolders(ctx, tx, source.Snapshot.ID)
		if err != nil {
			return "", err
		}
		if len(backings) != 0 {
			return "fork snapshot backing retained", nil
		}
	case "pause", "checkpoint":
		lifecycle, err := sandbox.LoadLifecycleStep(ctx, tx, parentID)
		if err != nil {
			return "", err
		}
		if lifecycle.Input.OwnerTenantID != source.Snapshot.TenantID || lifecycle.Input.Command.Action != parent.Request.Action {
			return "", fmt.Errorf("snapshot lifecycle publication scope changed")
		}
		if !workflow.IsTerminal(lifecycle.Status) {
			return unresolved, nil
		}
	case "build":
		build, err := supply.LoadSupply(ctx, tx, parentID)
		if err != nil {
			return "", err
		}
		if build.Input.Command.Action != parent.Request.Action || build.Input.Spec.TenantID != source.Snapshot.TenantID {
			return "", fmt.Errorf("snapshot supply publication scope changed")
		}
		if !workflow.IsTerminal(build.Status) {
			return unresolved, nil
		}
	default:
		return "", fmt.Errorf("unknown snapshot capture parent action %q", parent.Request.Action)
	}
	return "", nil
}
