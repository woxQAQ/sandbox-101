package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/types"
)

// ActiveReferences summarizes images and credential versions currently referenced
// by non-deleted sandboxes, VMs, or snapshots.
type ActiveReferences struct {
	ImageDigests       map[string]bool
	CredentialVersions map[string]bool
}

// CollectResult summarizes candidates, collected, and deferred sandbox/VM/snapshot GC items.
type CollectResult struct {
	Candidates []types.GCItem
	Collected  []types.GCItem
	Deferred   []types.GCItem
}

// Collect cleans up deleting VMs, deleting/unreferenced unpublished snapshots,
// and expired idempotency keys. When dryRun is true it only reports candidates.
func (s *Service) Collect(ctx context.Context, dryRun bool, batch int) (CollectResult, error) {
	var out CollectResult
	if batch <= 0 {
		batch = 64
	}

	processed, err := s.collectDeletingVMs(ctx, dryRun, batch, &out)
	if err != nil {
		return out, err
	}
	if err := s.collectSnapshots(ctx, dryRun, batch-processed, &out); err != nil {
		return out, err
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

func (s *Service) collectDeletingVMs(ctx context.Context, dryRun bool, limit int, out *CollectResult) (int, error) {
	deletingVMs, err := dbgen.New(s.database).ListCollectibleDeletingVMs(ctx)
	if err != nil {
		return 0, err
	}
	processed := 0
	for _, row := range deletingVMs {
		if processed >= limit {
			break
		}
		item := types.GCItem{
			Kind:     "vm",
			ID:       row.ID,
			TenantID: row.TenantID,
		}
		out.Candidates = append(out.Candidates, item)
		processed++
		if dryRun {
			continue
		}
		vm, decErr := vmRecordFromRow(row)
		if decErr != nil {
			slog.Warn("silo gc cleaning deleting vm with corrupted metadata", "vm", row.ID, errs.LogAttr(decErr))
		}
		if cleanErr := s.cleanupVM(ctx, vm); cleanErr != nil {
			item.Reason = cleanErr.Error()
			out.Deferred = append(out.Deferred, item)
			continue
		}
		out.Collected = append(out.Collected, item)
	}
	return processed, nil
}

func (s *Service) collectSnapshots(ctx context.Context, dryRun bool, limit int, out *CollectResult) error {
	q := dbgen.New(s.database)
	now := time.Now().UTC()
	allSnaps, err := q.ListAllSnapshots(ctx)
	if err != nil {
		return err
	}
	processed := 0
	for _, snap := range allSnaps {
		if processed >= limit {
			break
		}
		// Goldens are system infrastructure: only an explicit state='deleting'
		// (admin delete or an aborted capture) makes them collectible.
		reclaimable := snap.Kind != snapshot.KindNameGolden
		isUnpublished := reclaimable && snap.State == "ready" && snap.Published == 0
		isExpired := reclaimable && snap.State == "ready" && snap.Published == 1 && isSnapshotExpired(snap, now)
		canCollect := snap.State == "deleting" || isUnpublished || isExpired
		if !canCollect {
			continue
		}
		item := types.GCItem{
			Kind:     "snapshot",
			ID:       snap.ID,
			TenantID: snap.TenantID,
		}
		if (isExpired || isUnpublished) && !dryRun {
			mode := retireUnpublishedMode
			if isExpired {
				mode = retireExpiredMode
			}
			if s.retireAndCollectSnapshot(ctx, out, snapshotRetireRequest{
				snap: snap,
				mode: mode,
				now:  now,
			}) {
				processed++
			}
			continue
		}
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snap.ID)
		if err != nil {
			return err
		}
		if sbCount > 0 || s.snapshots.Pinned(snap.ID) {
			continue
		}
		out.Candidates = append(out.Candidates, item)
		processed++
		if dryRun {
			continue
		}
		s.collectSnapshotItem(ctx, out, snap, item)
	}
	return nil
}

type retireMode int

const (
	retireExpiredMode retireMode = iota
	retireUnpublishedMode
)

type retireOutcome int

const (
	retireNoop retireOutcome = iota
	retireUnpublished
	retireDeleting
)

type snapshotRetireRequest struct {
	snap dbgen.Snapshot
	mode retireMode
	now  time.Time
}

func (s *Service) retireAndCollectSnapshot(ctx context.Context, out *CollectResult, req snapshotRetireRequest) bool {
	item := types.GCItem{
		Kind:     "snapshot",
		ID:       req.snap.ID,
		TenantID: req.snap.TenantID,
	}
	outcome, retireErr := s.retireReadySnapshot(ctx, req.snap.ID, req.mode, req.now)
	if retireErr != nil {
		label := "expired"
		if req.mode == retireUnpublishedMode {
			label = "unpublished"
		}
		slog.Warn("silo failed to retire "+label+" snapshot", "snapshot", req.snap.ID, errs.LogAttr(retireErr))
		item.Reason = retireErr.Error()
		out.Deferred = append(out.Deferred, item)
		return true
	}
	switch outcome {
	case retireNoop:
		return false
	case retireUnpublished:
		item.Reason = "unpublished expired snapshot; referenced by active sandbox or clone"
		out.Deferred = append(out.Deferred, item)
		return true
	case retireDeleting:
		out.Candidates = append(out.Candidates, item)
		s.collectSnapshotItem(ctx, out, req.snap, item)
		return true
	default:
		return false
	}
}

func (s *Service) collectSnapshotItem(ctx context.Context, out *CollectResult, snap dbgen.Snapshot, item types.GCItem) {
	removed, cleanErr := s.cleanupSnapshot(ctx, snap)
	if cleanErr != nil {
		item.Reason = cleanErr.Error()
		out.Deferred = append(out.Deferred, item)
		return
	}
	if !removed {
		item.Reason = "referenced by active sandbox or clone"
		out.Deferred = append(out.Deferred, item)
		return
	}
	out.Collected = append(out.Collected, item)
}

// retireReadySnapshot atomically transitions a ready expired or unpublished
// snapshot to state='deleting' when unreferenced. For expired published
// snapshots still referenced by an active sandbox or in-process pin, it
// unpublishes the row (published=0) while preserving its files on disk.
func (s *Service) retireReadySnapshot(ctx context.Context, snapID string, mode retireMode, now time.Time) (retireOutcome, error) {
	outcome := retireNoop
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		current, err := q.GetSnapshot(ctx, snapID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if current.State != "ready" {
			return nil
		}
		switch mode {
		case retireExpiredMode:
			if current.Published != 1 || !isSnapshotExpired(current, now) {
				return nil
			}
		case retireUnpublishedMode:
			if current.Published != 0 {
				return nil
			}
		}
		sbCount, err := q.CountSandboxesUsingSnapshot(ctx, snapID)
		if err != nil {
			return err
		}
		if sbCount > 0 || s.snapshots.Pinned(snapID) {
			if mode == retireExpiredMode {
				if _, err = q.SetSnapshotPublished(ctx, dbgen.SetSnapshotPublishedParams{
					Published: 0,
					ExpiresAt: "",
					ID:        snapID,
				}); err != nil {
					return err
				}
				outcome = retireUnpublished
			}
			return nil
		}
		if _, err = q.MarkSnapshotDeleting(ctx, snapID); err != nil {
			return err
		}
		outcome = retireDeleting
		return nil
	})
	return outcome, err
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
		if manifest, decErr := s.snapshots.LoadManifest(snap.ID, snap.ManifestSha256); decErr == nil && manifest.Image != "" {
			refs.ImageDigests[manifest.Image] = true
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
