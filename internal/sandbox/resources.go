package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/types"
)

// SnapshotManifest aliases snapshot.Manifest for internal control-plane callers.
type SnapshotManifest = snapshot.Manifest

const (
	templateKind          = "template"
	checkpointKind        = "checkpoint"
	maxSnapshotTTLSeconds = int64(10 * 365 * 24 * time.Hour / time.Second)
)

func snapshotShape(snap dbgen.Snapshot) types.Shape {
	return types.Shape{
		VCPUs:     int(snap.Vcpus),
		MemoryMiB: snap.MemoryMib,
		DiskMiB:   snap.DiskMib,
	}
}

func snapshotStorageMiB(shape types.Shape) int64 {
	return shape.DiskMiB + shape.MemoryMiB
}

func validateSnapshotTTL(ttlSeconds int64) error {
	if ttlSeconds < 0 || ttlSeconds > maxSnapshotTTLSeconds {
		return errs.InvalidInput("sandbox.snapshot_ttl", "snapshot ttl_seconds must be nonnegative and within 10 years")
	}
	return nil
}

func snapshotExpiresAt(now time.Time, ttlSeconds int64) string {
	if ttlSeconds <= 0 {
		return ""
	}
	return now.UTC().Add(time.Duration(ttlSeconds) * time.Second).Format(time.RFC3339Nano)
}

func parseSnapshotExpiresAt(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, false
	}
	return parsed.UTC(), true
}

func resourceExpired(raw string, now time.Time) bool {
	expiresAt, ok := parseSnapshotExpiresAt(raw)
	return raw != "" && (!ok || !now.Before(expiresAt))
}

func resourceExpiry(raw string) *time.Time {
	if t, ok := parseSnapshotExpiresAt(raw); ok {
		return &t
	}
	return nil
}

func checkResourceAccess(p auth.Principal, tenantID, expiresAt string, err error) error {
	if p.SandboxID != "" {
		return auth.ErrForbidden
	}
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if (!p.Global() && p.TenantID != tenantID) || resourceExpired(expiresAt, time.Now()) {
		return ErrNotFound
	}
	return nil
}

type resourceRef struct {
	kind string
	id   string
}

func (ref resourceRef) remove(ctx context.Context, q *dbgen.Queries, tenantID string) error {
	switch ref.kind {
	case templateKind:
		return store.RequireOne(q.DeleteTemplate(ctx, dbgen.DeleteTemplateParams{
			ID:       ref.id,
			TenantID: tenantID,
		}))
	case checkpointKind:
		return store.RequireOne(q.DeleteCheckpoint(ctx, dbgen.DeleteCheckpointParams{
			ID:       ref.id,
			TenantID: tenantID,
		}))
	default:
		return ErrConflict
	}
}

func resourceSnapshot(ctx context.Context, q *dbgen.Queries, p auth.Principal, ref resourceRef) (dbgen.Snapshot, error) {
	switch ref.kind {
	case templateKind:
		row, err := getTemplate(ctx, q, p, ref.id)
		return row.Snapshot, err
	case checkpointKind:
		row, err := getCheckpoint(ctx, q, p, ref.id)
		return row.Snapshot, err
	default:
		return dbgen.Snapshot{}, ErrNotFound
	}
}

func (ref resourceRef) recheck(ctx context.Context, tx *sql.Tx, tenantID string, snap dbgen.Snapshot) error {
	current, err := resourceSnapshot(ctx, dbgen.New(tx), auth.Principal{
		TenantID: tenantID,
	}, ref)
	if err != nil {
		return err
	}
	if current != snap {
		return ErrNotFound
	}
	return nil
}

func validateSnapshotManifest(snap dbgen.Snapshot, m SnapshotManifest) error {
	if m.ID != snap.ID || m.TenantID != snap.TenantID || m.Image != snap.ImageDigest || m.Shape != snapshotShape(snap) {
		return errs.Fail(ErrIncompatible, "sandbox.snapshot.metadata", slog.String("snapshot", snap.ID))
	}
	if !m.HasGuestFeature(snapshot.GuestFeatureWorkloadFreezer) {
		return errs.Fail(ErrIncompatible, "sandbox.snapshot.missing_workload_freezer", slog.String("snapshot", snap.ID))
	}
	return nil
}

func (s *Service) loadManifest(snap dbgen.Snapshot) (SnapshotManifest, error) {
	m, err := s.snapshots.ReadManifestFromDisk(snap.ID, snap.ManifestSha256)
	if err != nil {
		if !fsx.IsTransientIOError(err) {
			err = errs.Mark(err, ErrIncompatible, "sandbox.snapshot.manifest", slog.String("snapshot", snap.ID))
		}
		return SnapshotManifest{}, err
	}
	if err := validateSnapshotManifest(snap, m); err != nil {
		return SnapshotManifest{}, err
	}
	if !storage.CompleteCaptureFiles(m.Files) {
		return SnapshotManifest{}, ErrIncompatible
	}
	return m, nil
}

func suspendedSnapshot(ctx context.Context, tx *sql.Tx, row dbgen.Sandbox) (dbgen.Snapshot, error) {
	q := dbgen.New(tx)
	current, err := q.GetSandbox(ctx, row.ID)
	if err != nil {
		return dbgen.Snapshot{}, err
	}
	if current.State != types.StatePaused || current.Fenced != 0 || current.TenantID != row.TenantID ||
		!current.SuspendedSnapshotID.Valid || current.SuspendedSnapshotID != row.SuspendedSnapshotID {
		return dbgen.Snapshot{}, ErrConflict
	}
	settings, present, err := store.UnmarshalDoc[Settings](current.Settings)
	if err != nil || !present || !time.Now().Before(settings.PausedUntil) {
		return dbgen.Snapshot{}, ErrConflict
	}
	snap, err := q.GetSnapshot(ctx, current.SuspendedSnapshotID.String)
	if errors.Is(err, sql.ErrNoRows) {
		return dbgen.Snapshot{}, ErrConflict
	}
	if err != nil {
		return dbgen.Snapshot{}, err
	}
	if snap.State != "ready" || snap.TenantID != row.TenantID || snap.ImageDigest != current.ImageDigest ||
		snap.Vcpus != current.Vcpus || snap.MemoryMib != current.MemoryMib || snap.DiskMib != current.DiskMib {
		return dbgen.Snapshot{}, ErrConflict
	}
	return snap, nil
}

func (s *Service) pinSource(ctx context.Context, resolve func(*sql.Tx) (dbgen.Snapshot, error)) (dbgen.Snapshot, SnapshotManifest, func(), error) {
	var snap dbgen.Snapshot
	var release func()
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		var err error
		snap, err = resolve(tx)
		if err != nil {
			return err
		}
		release = s.snapshots.Pin(snap.ID)
		return nil
	})
	var m SnapshotManifest
	if err == nil {
		m, err = s.loadManifest(snap)
	}
	if err != nil {
		if release != nil {
			release()
		}
		return dbgen.Snapshot{}, SnapshotManifest{}, nil, err
	}
	return snap, m, release, nil
}

func (s *Service) cleanupRetired(ctx context.Context, id string) {
	if _, err := s.cleanupSnapshot(context.WithoutCancel(ctx), id); err != nil {
		slog.Warn("silo deferred snapshot cleanup", "snapshot", id, errs.LogAttr(err))
	}
}

func (s *Service) deleteResource(ctx context.Context, principal auth.Principal, key string, ref resourceRef) error {
	op := "sandbox.delete_" + ref.kind
	if principal.SandboxID != "" || principal.TenantID == "" {
		return errs.Fail(auth.ErrForbidden, op)
	}
	var action string
	switch ref.kind {
	case templateKind:
		if ref.id == "" {
			return errs.InvalidInput(op, "delete requires a template id")
		}
		action = idemActionTemplateDelete
	case checkpointKind:
		if ref.id == "" {
			return errs.InvalidInput(op, "delete requires a checkpoint id")
		}
		action = idemActionCheckpointDelete
	default:
		return ErrNotFound
	}
	end, err := s.beginMutation()
	if err != nil {
		return err
	}
	defer end()

	_, err = runIdempotent(ctx, s, idemSpec{
		ScopeID: principal.TenantID,
		Key:     key,
		Action:  action,
		Request: struct {
			ResourceID string `json:"snapshot_id"`
		}{ref.id},
	}, func(guard *idemGuard) (struct{}, error) {
		var snapID string
		var canDeleteNow bool
		if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			q := dbgen.New(tx)
			snap, err := resourceSnapshot(ctx, q, principal, ref)
			if err != nil {
				return err
			}
			if err := ref.remove(ctx, q, snap.TenantID); err != nil {
				return err
			}
			snapID = snap.ID
			canDeleteNow, err = s.retireSnapshotIfUnusedInTx(ctx, tx, snapID, true)
			if err != nil {
				return err
			}
			guard.MarkMutated()
			return nil
		}); err != nil {
			return struct{}{}, err
		}
		if canDeleteNow {
			s.cleanupRetired(ctx, snapID)
		}
		return struct{}{}, nil
	})
	return err
}
