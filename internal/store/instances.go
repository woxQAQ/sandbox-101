package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/woxQAQ/silo/internal/store/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

func (r reader) GetInstance(id string) (InstanceRecord, error) {
	return instance(r.q.GetInstance(r.ctx, id))
}

func (r reader) GetLiveInstanceForSandbox(id string) (InstanceRecord, error) {
	return instance(r.q.GetLiveInstanceForSandbox(r.ctx, optional(id)))
}

func (r reader) ListUnreleasedInstances() ([]InstanceRecord, error) {
	rows, err := r.q.ListUnreleasedInstances(r.ctx)
	return records(rows, err, instance)
}

func (r reader) ListReleasingInstances(limit int) ([]InstanceRecord, error) {
	rows, err := r.q.ListReleasingInstances(r.ctx, int64(limit))
	return records(rows, err, instance)
}

func (r reader) ListEvictableStandbyInstances(limit int) ([]InstanceRecord, error) {
	rows, err := r.q.ListEvictableStandbyInstances(r.ctx, int64(limit))
	return records(rows, err, instance)
}

func (r reader) CountUnreleasedInstancesForImage(digest string) (int64, error) {
	return r.q.CountUnreleasedInstancesForImage(r.ctx, digest)
}

func (r reader) CountUnreleasedInstancesForSnapshot(id string) (int64, error) {
	return r.q.CountUnreleasedInstancesForSnapshot(r.ctx, optional(id))
}

func standbyQuery(digest string, s types.Shape) dbgen.ListStandbyInstancesForSourceParams {
	return dbgen.ListStandbyInstancesForSourceParams{
		ImageDigest:    digest,
		ShapeVcpus:     int64(s.VCPUs),
		ShapeMemoryMib: int64(s.MemoryMiB),
		ShapeDiskMib:   int64(s.DiskMiB),
		MaxRows:        -1,
	}
}

func (r reader) ListStandbyInstances(digest string, s types.Shape) ([]InstanceRecord, error) {
	rows, err := r.q.ListStandbyInstancesForSource(r.ctx, standbyQuery(digest, s))
	return records(rows, err, instance)
}

func (r reader) checkOwner(id, digest string, s types.Shape) (SandboxRecord, error) {
	rec, err := r.GetSandboxByID(id)
	if err != nil {
		return SandboxRecord{}, err
	}
	if rec.Sandbox.State.Terminal() || rec.BaseImageDigest != digest || rec.Sandbox.Shape != s {
		return SandboxRecord{}, conflict("store.instance.owner")
	}
	return rec, nil
}

func (r reader) checkInstance(rec InstanceRecord) error {
	if err := r.readyImage(rec.ImageDigest); err != nil {
		return err
	}
	if rec.SandboxID == "" {
		if rec.SourceSnapshotID != "" || rec.BackingBytes != 0 {
			return conflict("store.standby.snapshot")
		}
		return nil
	}
	owner, err := r.checkOwner(rec.SandboxID, rec.ImageDigest, rec.Shape)
	if err != nil {
		return err
	}
	if rec.SourceSnapshotID == "" {
		return nil
	}
	src, err := snapshot(r.q.GetSnapshotByID(r.ctx, rec.SourceSnapshotID))
	if err != nil {
		return err
	}
	if src.Snapshot.Namespace != owner.Sandbox.Namespace {
		return dbError(sql.ErrNoRows)
	}
	if src.Snapshot.State != types.SnapshotStateReady || src.Snapshot.ImageDigest != rec.ImageDigest || src.Snapshot.Shape != rec.Shape {
		return conflict("store.instance.snapshot")
	}
	return nil
}

func (t *transaction) CreateInstance(rec InstanceRecord) error {
	if err := t.checkInstance(rec); err != nil {
		return err
	}
	t.capacityDirty = true
	return dbError(t.q.CreateInstance(t.ctx, dbgen.CreateInstanceParams{
		ID:               rec.ID,
		State:            string(rec.State),
		SandboxID:        optional(rec.SandboxID),
		ImageDigest:      rec.ImageDigest,
		SourceSnapshotID: optional(rec.SourceSnapshotID),
		ShapeVcpus:       int64(rec.Shape.VCPUs),
		ShapeMemoryMib:   int64(rec.Shape.MemoryMiB),
		ShapeDiskMib:     int64(rec.Shape.DiskMiB),
		CgroupPath:       rec.CgroupPath,
		BootID:           rec.BootID,
		BackingBytes:     int64(rec.BackingBytes),
		ReceiptJson:      metadata(rec.Receipt),
		CreatedAt:        stamp(rec.CreatedAt),
		UpdatedAt:        stamp(rec.UpdatedAt),
	}))
}

func (t *transaction) MarkInstanceStandby(id string, receipt json.RawMessage, now time.Time) error {
	t.capacityDirty = true
	return changed(t.q.MarkInstanceStandby(t.ctx, dbgen.MarkInstanceStandbyParams{
		ID:          id,
		ReceiptJson: metadata(receipt),
		UpdatedAt:   stamp(now),
	}))
}

func (t *transaction) ClaimStandbyInstance(req ClaimStandbyRequest) (InstanceRecord, error) {
	owner, err := t.checkOwner(req.SandboxID, req.ImageDigest, req.Shape)
	if err != nil {
		return InstanceRecord{}, err
	}
	if owner.Sandbox.Source.Kind != types.SandboxSourceImage {
		return InstanceRecord{}, conflict("store.standby.source")
	}
	query := standbyQuery(req.ImageDigest, req.Shape)
	query.MaxRows = 1
	rows, err := t.q.ListStandbyInstancesForSource(t.ctx, query)
	if err != nil {
		return InstanceRecord{}, dbError(err)
	}
	if len(rows) == 0 {
		return InstanceRecord{}, dbError(sql.ErrNoRows)
	}
	id := rows[0].ID
	t.capacityDirty = true
	if err := changed(t.q.ClaimStandbyInstanceByID(t.ctx, dbgen.ClaimStandbyInstanceByIDParams{
		ID:        id,
		SandboxID: optional(req.SandboxID),
		UpdatedAt: stamp(req.UpdatedAt),
	})); err != nil {
		return InstanceRecord{}, err
	}
	return t.GetInstance(id)
}

func (t *transaction) MarkInstanceActive(id string, receipt json.RawMessage, now time.Time) error {
	t.capacityDirty = true
	return changed(t.q.MarkInstanceActive(t.ctx, dbgen.MarkInstanceActiveParams{
		ID:          id,
		ReceiptJson: metadata(receipt),
		UpdatedAt:   stamp(now),
	}))
}

func (t *transaction) MarkInstanceReleasing(id string, now time.Time) error {
	t.capacityDirty = true
	return changed(t.q.MarkInstanceReleasing(t.ctx, dbgen.MarkInstanceReleasingParams{
		ID:        id,
		UpdatedAt: stamp(now),
	}))
}

func (t *transaction) MarkInstanceReleased(id string, now time.Time) error {
	t.capacityDirty = true
	return changed(t.q.MarkInstanceReleased(t.ctx, dbgen.MarkInstanceReleasedParams{
		ID:        id,
		UpdatedAt: stamp(now),
	}))
}

func (t *transaction) MarkAllStandbyReleasing(now time.Time) (int64, error) {
	t.capacityDirty = true
	return t.q.MarkAllStandbyReleasing(t.ctx, stamp(now))
}

func (t *transaction) DeleteReleasedInstancesBefore(cutoff time.Time) (int64, error) {
	return t.q.DeleteReleasedInstancesBefore(t.ctx, stamp(cutoff))
}

func (r reader) ComputeCapacityLedger() (CapacityLedger, error) {
	a, err := r.q.AggregateInstanceCapacity(r.ctx)
	if err != nil {
		return CapacityLedger{}, err
	}
	b, err := r.q.AggregateStaticDiskBytes(r.ctx)
	if err != nil {
		return CapacityLedger{}, err
	}
	if a.CommittedVcpus > math.MaxUint32 || a.StandbyVcpus > math.MaxUint32 || uint64(a.CommittedDiskMib) > (math.MaxUint64-uint64(a.BackingBytes))>>20 || a.StandbyDiskMib > math.MaxUint64>>20 {
		return CapacityLedger{}, errors.New("capacity ledger overflow")
	}
	return CapacityLedger{
		Committed: types.Capacity{
			VCPUs:     uint32(a.CommittedVcpus),
			MemoryMiB: uint64(a.CommittedMemoryMib),
			DiskBytes: uint64(a.CommittedDiskMib)<<20 + uint64(a.BackingBytes),
		},
		PreemptibleStandby: types.Capacity{
			VCPUs:     uint32(a.StandbyVcpus),
			MemoryMiB: uint64(a.StandbyMemoryMib),
			DiskBytes: uint64(a.StandbyDiskMib) << 20,
		},
		ImageDiskBytes:    uint64(b.ImageDiskBytes),
		SnapshotDiskBytes: uint64(b.SnapshotDiskBytes),
	}, nil
}

func (t *transaction) SetInstanceBackingBytes(id string, size uint64) error {
	t.capacityDirty = true
	return changed(t.q.SetInstanceBackingBytes(t.ctx, dbgen.SetInstanceBackingBytesParams{
		ID:           id,
		BackingBytes: int64(size),
	}))
}
