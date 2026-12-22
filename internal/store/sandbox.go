package store

import (
	"encoding/json"
	"math"
	"time"

	"github.com/woxQAQ/silo/internal/store/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

func (r reader) GetSandbox(ns, id string) (SandboxRecord, error) {
	return sandbox(r.q.GetSandbox(r.ctx, dbgen.GetSandboxParams{
		Namespace: ns,
		ID:        id,
	}))
}

func (r reader) GetSandboxByID(id string) (SandboxRecord, error) {
	return sandbox(r.q.GetSandboxByID(r.ctx, id))
}

func (r reader) ListExpiredSandboxes(now time.Time, limit int) ([]SandboxRecord, error) {
	rows, err := r.q.ListExpiredSandboxes(r.ctx, dbgen.ListExpiredSandboxesParams{
		Now:     stamp(now),
		MaxRows: int64(limit),
	})
	return records(rows, err, sandbox)
}

func (r reader) ListPendingSandboxes() ([]SandboxRecord, error) {
	rows, err := r.q.ListPendingSandboxes(r.ctx)
	return records(rows, err, sandbox)
}

func (r reader) ListRunningSandboxes() ([]SandboxRecord, error) {
	rows, err := r.q.ListRunningSandboxes(r.ctx)
	return records(rows, err, sandbox)
}

func (r reader) checkSource(rec SandboxRecord) error {
	v := rec.Sandbox
	switch v.Source.Kind {
	case types.SandboxSourceImage:
		if v.Source.ID != rec.BaseImageDigest {
			return conflict("store.source.image")
		}
	case types.SandboxSourceSnapshot:
		src, err := r.GetSnapshot(v.Namespace, v.Source.ID)
		if err != nil {
			return err
		}
		if src.Snapshot.State != types.SnapshotStateReady || src.Snapshot.ImageDigest != rec.BaseImageDigest || src.Snapshot.Shape != v.Shape {
			return conflict("store.source.snapshot")
		}
	default:
		return invalid("store.source")
	}
	return r.readyImage(rec.BaseImageDigest)
}

func (r reader) checkSleep(v types.Sandbox, id string) error {
	if id == "" {
		if v.State == types.SandboxStatePaused {
			return conflict("store.pause.missing")
		}
		return nil
	}
	rec, err := r.GetInternalSnapshot(id)
	if err != nil {
		return err
	}
	if rec.Snapshot.Namespace != v.Namespace || rec.InternalSandboxID != v.ID {
		return types.NewError(types.ErrCodeNotFound, "store.pause.owner", "", nil)
	}
	if v.State != types.SandboxStatePaused || rec.Snapshot.State != types.SnapshotStateReady {
		return conflict("store.pause.state")
	}
	return nil
}

func (t *transaction) CreateSandbox(rec SandboxRecord) error {
	v := rec.Sandbox
	if v.Revision > 1 {
		return invalid("store.create.revision")
	}
	if rec.TTLSeconds == 0 || rec.TTLSeconds > math.MaxInt64 {
		return invalid("store.create.ttl")
	}
	if err := t.checkSource(rec); err != nil {
		return err
	}
	if err := t.checkSleep(v, rec.SleepSnapshotID); err != nil {
		return err
	}
	if err := (types.EgressSpec{
		AllowedHosts: v.AllowedHosts,
		SealedBlob:   rec.SealedBlob,
	}).Validate(); err != nil {
		return invalid("store.create.egress")
	}
	guest, err := json.Marshal(v.Guest)
	if err != nil {
		return err
	}
	labels, err := json.Marshal(v.Labels)
	if err != nil {
		return err
	}
	hosts, err := json.Marshal(v.AllowedHosts)
	if err != nil {
		return err
	}
	return dbError(t.q.CreateSandbox(t.ctx, dbgen.CreateSandboxParams{
		ID:               v.ID,
		Namespace:        v.Namespace,
		State:            string(v.State),
		PendingOp:        string(rec.PendingOp),
		PendingMetaJson:  metadata(rec.PendingMeta),
		Revision:         1,
		SourceKind:       string(v.Source.Kind),
		SourceID:         v.Source.ID,
		BaseImageDigest:  rec.BaseImageDigest,
		ShapeVcpus:       int64(v.Shape.VCPUs),
		ShapeMemoryMib:   int64(v.Shape.MemoryMiB),
		ShapeDiskMib:     int64(v.Shape.DiskMiB),
		LabelsJson:       string(labels),
		GuestJson:        string(guest),
		OnExpire:         string(v.Lifecycle.OnExpire),
		AutoRenew:        flag(v.Lifecycle.AutoRenew),
		WakeOnAccess:     flag(v.Lifecycle.WakeOnAccess),
		AllowedHostsJson: string(hosts),
		SealedBlob:       rec.SealedBlob,
		SleepSnapshotID:  optional(rec.SleepSnapshotID),
		TtlSeconds:       int64(rec.TTLSeconds),
		ExpiresAt:        stamp(v.ExpiresAt),
		FailureReason:    v.FailureReason,
		CreatedAt:        stamp(v.CreatedAt),
		UpdatedAt:        stamp(v.UpdatedAt),
	}))
}

// Resolve a failed compare-and-swap in the same namespace. Missing rows must
// never be distinguishable from another namespace's rows.
func (t *transaction) updated(ns, id string, n int64, err error) (SandboxRecord, error) {
	if err != nil {
		return SandboxRecord{}, dbError(err)
	}
	rec, err := t.GetSandbox(ns, id)
	if err != nil {
		return SandboxRecord{}, err
	}
	if n != 1 {
		return SandboxRecord{}, conflict("store.sandbox.update")
	}
	return rec, nil
}

func (t *transaction) SetSandboxPending(u SandboxPendingUpdate) (SandboxRecord, error) {
	if u.PendingOp == PendingOpNone {
		return SandboxRecord{}, invalid("store.pending")
	}
	n, err := t.q.SetSandboxPending(t.ctx, dbgen.SetSandboxPendingParams{
		ID:               u.SandboxID,
		Namespace:        u.Namespace,
		ExpectedRevision: int64(u.ExpectedRevision),
		PendingOp:        string(u.PendingOp),
		PendingMetaJson:  metadata(u.PendingMeta),
		UpdatedAt:        stamp(u.UpdatedAt),
	})
	return t.updated(u.Namespace, u.SandboxID, n, err)
}

func (t *transaction) ClearSandboxPending(id string, now time.Time) error {
	return changed(t.q.ClearSandboxPending(t.ctx, dbgen.ClearSandboxPendingParams{
		ID:        id,
		UpdatedAt: stamp(now),
	}))
}

func (t *transaction) RenewSandbox(u RenewSandboxUpdate) (SandboxRecord, error) {
	if u.TTLSeconds > math.MaxInt64 {
		return SandboxRecord{}, invalid("store.renew.ttl")
	}
	n, err := t.q.RenewSandbox(t.ctx, dbgen.RenewSandboxParams{
		ID:               u.SandboxID,
		Namespace:        u.Namespace,
		ExpectedRevision: int64(u.ExpectedRevision),
		TtlSeconds:       int64(u.TTLSeconds),
		ExpiresAt:        stamp(u.ExpiresAt),
		UpdatedAt:        stamp(u.UpdatedAt),
	})
	return t.updated(u.Namespace, u.SandboxID, n, err)
}

func (t *transaction) SetSandboxEgress(u SetEgressUpdate) (SandboxRecord, error) {
	if err := u.Egress.Validate(); err != nil {
		return SandboxRecord{}, invalid("store.egress")
	}
	hosts, err := json.Marshal(u.Egress.AllowedHosts)
	if err != nil {
		return SandboxRecord{}, err
	}
	n, err := t.q.SetSandboxEgress(t.ctx, dbgen.SetSandboxEgressParams{
		ID:               u.SandboxID,
		Namespace:        u.Namespace,
		ExpectedRevision: int64(u.ExpectedRevision),
		AllowedHostsJson: string(hosts),
		SealedBlob:       u.Egress.SealedBlob,
		UpdatedAt:        stamp(u.UpdatedAt),
	})
	return t.updated(u.Namespace, u.SandboxID, n, err)
}

func canTransition(from, to types.SandboxState) bool {
	switch to {
	case types.SandboxStateRunning:
		return from == types.SandboxStateCreating || from == types.SandboxStatePaused
	case types.SandboxStatePaused:
		return from == types.SandboxStateRunning
	case types.SandboxStateFailed:
		return !from.Terminal()
	case types.SandboxStateDestroyed:
		return from != types.SandboxStateDestroyed
	}
	return false
}

func (t *transaction) CommitSandboxTransition(u SandboxTransitionUpdate) (SandboxRecord, error) {
	rec, err := t.GetSandbox(u.Namespace, u.SandboxID)
	if err != nil {
		return SandboxRecord{}, err
	}
	v := rec.Sandbox
	if u.ExpectedRevision != 0 && v.Revision != u.ExpectedRevision {
		return SandboxRecord{}, conflict("store.transition.revision")
	}
	if !canTransition(v.State, u.NextState) {
		return SandboxRecord{}, conflict("store.transition.terminal")
	}
	v.State = u.NextState
	if err := t.checkSleep(v, u.SleepSnapshotID); err != nil {
		return SandboxRecord{}, err
	}
	n, err := t.q.CommitSandboxTransition(t.ctx, dbgen.CommitSandboxTransitionParams{
		ID:               u.SandboxID,
		Namespace:        u.Namespace,
		NextState:        string(u.NextState),
		ExpectedRevision: int64(u.ExpectedRevision),
		SleepSnapshotID:  optional(u.SleepSnapshotID),
		FailureReason:    u.FailureReason,
		UpdatedAt:        stamp(u.UpdatedAt),
	})
	return t.updated(u.Namespace, u.SandboxID, n, err)
}
