package sandbox

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// ActiveReferences summarizes images and credential versions currently referenced
// by non-deleted sandboxes, VMs, or snapshots.
type ActiveReferences struct {
	ImageDigests       map[string]bool
	CredentialVersions map[string]bool
}

// CollectResult reports VM, expired resource and physical snapshot candidates.
type CollectResult struct {
	Candidates []types.GCItem
	Collected  []types.GCItem
	Deferred   []types.GCItem
}

func (out *CollectResult) record(item types.GCItem, err error) {
	if err != nil {
		item.Reason = err.Error()
		out.Deferred = append(out.Deferred, item)
		return
	}
	out.Collected = append(out.Collected, item)
}

// Collect shares one candidate budget across VMs, expired references and files.
func (s *Service) Collect(ctx context.Context, dryRun bool, batch int) (CollectResult, error) {
	var out CollectResult
	if batch <= 0 {
		batch = 64
	}
	batch = min(batch, 1024)
	if err := s.collectDeletingVMs(ctx, dryRun, batch, &out); err != nil {
		return out, err
	}
	if len(out.Candidates) < batch {
		if err := s.collectSnapshots(ctx, dryRun, batch, &out); err != nil {
			return out, err
		}
	}
	if !dryRun {
		retentionCutoff := time.Now().UTC().Add(-idempotencyRetention).Format(time.RFC3339Nano)
		_ = store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).PurgeOldIdempotencyKeys(ctx, retentionCutoff)
			return err
		})
	}
	return out, nil
}

func (s *Service) collectDeletingVMs(ctx context.Context, dryRun bool, batch int, out *CollectResult) error {
	deletingVMs, err := dbgen.New(s.database).ListCollectibleDeletingVMs(ctx)
	if err != nil {
		return err
	}
	for _, row := range deletingVMs {
		if len(out.Candidates) >= batch {
			break
		}
		item := types.GCItem{
			Kind:     "vm",
			ID:       row.ID,
			TenantID: row.TenantID,
		}
		out.Candidates = append(out.Candidates, item)
		if dryRun {
			continue
		}
		vm, decErr := vmRecordFromRow(row)
		if decErr != nil {
			slog.Warn("silo gc cleaning deleting vm with corrupted metadata", "vm", row.ID, errs.LogAttr(decErr))
		}
		out.record(item, s.cleanupVM(ctx, vm))
	}
	return nil
}

type expiredReference struct {
	item       types.GCItem
	snapshotID string
	deadline   time.Time
}

func expiredReferences(ctx context.Context, db store.DBTX, snapshotID string, now time.Time) ([]expiredReference, error) {
	q := dbgen.New(db)
	var rows []dbgen.ExpiringResource
	var err error
	if snapshotID == "" {
		rows, err = q.ListExpiringResources(ctx)
	} else {
		rows, err = q.ListExpiringResourcesForSnapshot(ctx, snapshotID)
	}
	if err != nil {
		return nil, err
	}
	var refs []expiredReference
	for _, row := range rows {
		deadline, ok := parseSnapshotExpiresAt(row.ExpiresAt)
		if ok && now.Before(deadline) {
			continue
		}
		refs = append(refs, expiredReference{
			item: types.GCItem{
				Kind:     row.Kind,
				ID:       row.ID,
				TenantID: row.TenantID,
			},
			snapshotID: row.SnapshotID,
			deadline:   deadline,
		})
	}
	return refs, nil
}

func (ref expiredReference) remove(ctx context.Context, tx *sql.Tx) error {
	resource := resourceRef{
		kind: ref.item.Kind,
		id:   ref.item.ID,
	}
	return resource.remove(ctx, dbgen.New(tx), ref.item.TenantID)
}

// retireSnapshotIfUnusedInTx releases quota in the same commit as the last
// reference. Only foreground operations may prune beyond a GC batch.
func (s *Service) retireSnapshotIfUnusedInTx(ctx context.Context, tx *sql.Tx, id string, pruneExpired bool) (bool, error) {
	if id == "" {
		return false, nil
	}
	if pruneExpired {
		refs, err := expiredReferences(ctx, tx, id, time.Now())
		if err != nil {
			return false, err
		}
		for _, ref := range refs {
			if err := ref.remove(ctx, tx); err != nil {
				return false, err
			}
		}
	}
	if s.snapshots.Pinned(id) {
		return false, nil
	}
	n, err := dbgen.New(tx).RetireUnusedSnapshot(ctx, id)
	return n == 1, err
}

type snapshotGCPlan struct {
	refs      []expiredReference
	snapshots []types.GCItem
}

func (s *Service) collectSnapshots(ctx context.Context, dryRun bool, batch int, out *CollectResult) error {
	// Select both phases in one view. A failed removal may block a planned
	// snapshot, so every physical candidate is checked again under the writer.
	limit := batch - len(out.Candidates)
	plan, err := store.WithReadTx(ctx, s.database, func(tx *sql.Tx) (snapshotGCPlan, error) {
		var plan snapshotGCPlan
		refs, err := expiredReferences(ctx, tx, "", time.Now())
		if err != nil {
			return plan, err
		}
		// RFC3339Nano has variable precision and does not sort lexically.
		slices.SortFunc(refs, func(a, b expiredReference) int {
			return cmp.Or(a.deadline.Compare(b.deadline), cmp.Compare(a.item.Kind, b.item.Kind), cmp.Compare(a.item.ID, b.item.ID))
		})
		if len(refs) >= limit {
			plan.refs = slices.Clone(refs[:limit])
			return plan, nil
		}
		plan.refs = refs
		removed := make(map[string]int64)
		for _, ref := range refs {
			removed[ref.snapshotID]++
		}
		rows, err := dbgen.New(tx).ListSnapshotReferenceCounts(ctx)
		if err != nil {
			return plan, err
		}
		for _, row := range rows {
			if row.Refs == removed[row.ID] && !s.snapshots.Pinned(row.ID) {
				plan.snapshots = append(plan.snapshots, types.GCItem{
					Kind:     "snapshot",
					ID:       row.ID,
					TenantID: row.TenantID,
				})
				if len(refs)+len(plan.snapshots) == limit {
					break
				}
			}
		}
		return plan, nil
	})
	if err != nil {
		return err
	}
	for _, ref := range plan.refs {
		out.Candidates = append(out.Candidates, ref.item)
		if dryRun {
			continue
		}
		err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			if time.Now().Before(ref.deadline) {
				return errors.New("resource is no longer expired")
			}
			if err := ref.remove(ctx, tx); err != nil {
				return err
			}
			_, err := s.retireSnapshotIfUnusedInTx(ctx, tx, ref.snapshotID, false)
			return err
		})
		out.record(ref.item, err)
	}
	out.Candidates = append(out.Candidates, plan.snapshots...)
	if !dryRun {
		for _, item := range plan.snapshots {
			out.record(item, s.collectSnapshot(ctx, item.ID))
		}
	}
	return nil
}

func (s *Service) collectSnapshot(ctx context.Context, id string) error {
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		snap, err := dbgen.New(tx).GetSnapshot(ctx, id)
		if err != nil {
			return err
		}
		if snap.State == "deleting" {
			return nil
		}
		retired, err := s.retireSnapshotIfUnusedInTx(ctx, tx, id, false)
		if err != nil {
			return err
		}
		if !retired {
			return errors.New("snapshot no longer eligible for retirement")
		}
		return nil
	})
	if err != nil {
		return err
	}
	removed, err := s.cleanupSnapshot(ctx, id)
	if err != nil {
		return err
	}
	if !removed {
		return errors.New("snapshot cleanup blocked by a reference or pin")
	}
	return nil
}

// ActiveReferences returns all image digests and credential version IDs
// currently referenced by live sandboxes, VMs, or snapshots.
func (s *Service) ActiveReferences(ctx context.Context) (ActiveReferences, error) {
	refs := ActiveReferences{
		ImageDigests:       map[string]bool{},
		CredentialVersions: map[string]bool{},
	}
	q := dbgen.New(s.database)

	vms, err := q.ListVMs(ctx)
	if err != nil {
		return refs, err
	}
	for _, vm := range vms {
		if vm.ImageDigest != "" {
			refs.ImageDigests[vm.ImageDigest] = true
		}
	}

	snaps, err := q.ListAllSnapshots(ctx)
	if err != nil {
		return refs, err
	}
	for _, snap := range snaps {
		if snap.ImageDigest != "" {
			refs.ImageDigests[snap.ImageDigest] = true
		}
	}

	sbs, err := q.ListSandboxes(ctx)
	if err != nil {
		return refs, err
	}
	for _, sb := range sbs {
		if sb.State == types.StateTerminated {
			continue
		}
		if sb.ImageDigest != "" {
			refs.ImageDigests[sb.ImageDigest] = true
		}
		if settings, present, decErr := store.UnmarshalDoc[Settings](sb.Settings); decErr == nil && present && settings.CredentialsVersion != "" {
			refs.CredentialVersions[settings.CredentialsVersion] = true
		}
	}

	return refs, nil
}
