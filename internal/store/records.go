package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/store/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

// SQLite compares timestamps as TEXT. Keep fractional seconds at fixed width
// so a whole second always sorts before its fractional successors.
const timestamp = "2006-01-02T15:04:05.000000000Z"

func stamp(t time.Time) string {
	return t.UTC().Format(timestamp)
}

func optional(s string) sql.NullString {
	return sql.NullString{
		String: s,
		Valid:  s != "",
	}
}

func flag(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func metadata(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "{}"
	}
	return string(raw)
}

// A malformed persisted field invalidates the whole record, including a
// recovery scan. Never substitute a zero time or a partial policy.
type decoder struct {
	err error
}

func (d *decoder) date(s string) time.Time {
	if d.err != nil {
		return time.Time{}
	}
	var t time.Time
	t, d.err = time.Parse(timestamp, s)
	return t
}

func (d *decoder) json(raw string, dst any) {
	if d.err == nil {
		d.err = json.Unmarshal([]byte(raw), dst)
	}
}

func (d *decoder) meta(raw string) json.RawMessage {
	if d.err == nil && !json.Valid([]byte(raw)) {
		d.err = errors.New("invalid stored metadata")
	}
	return json.RawMessage(raw)
}

func records[Row, Record any](rows []Row, err error, decode func(Row, error) (Record, error)) ([]Record, error) {
	if err != nil {
		return nil, dbError(err)
	}
	out := make([]Record, 0, len(rows))
	for _, row := range rows {
		rec, err := decode(row, nil)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func image(row dbgen.Image, err error) (ImageRecord, error) {
	if err != nil {
		return ImageRecord{}, dbError(err)
	}
	var d decoder
	var guest types.GuestConfig
	d.json(row.DefaultGuestJson, &guest)
	rec := ImageRecord{
		Image: types.Image{
			Digest:       row.Digest,
			State:        types.ImageState(row.State),
			Arch:         row.Arch,
			DefaultGuest: guest,
			SizeBytes:    uint64(row.SizeBytes),
			CreatedAt:    d.date(row.CreatedAt),
		},
		StorageMeta: d.meta(row.StorageMetaJson),
		UpdatedAt:   d.date(row.UpdatedAt),
	}
	return rec, d.err
}

func snapshot(row dbgen.Snapshot, err error) (SnapshotRecord, error) {
	if err != nil {
		return SnapshotRecord{}, dbError(err)
	}
	var d decoder
	rec := SnapshotRecord{
		Snapshot: types.Snapshot{
			ID:                row.ID,
			Namespace:         row.Namespace,
			State:             types.SnapshotState(row.State),
			SourceSandboxID:   row.SourceSandboxID,
			ImageDigest:       row.ImageDigest,
			Shape:             shape(row.ShapeVcpus, row.ShapeMemoryMib, row.ShapeDiskMib),
			CompatFingerprint: row.CompatFingerprint,
			SizeBytes:         uint64(row.SizeBytes),
			CreatedAt:         d.date(row.CreatedAt),
		},
		StorageMeta:       d.meta(row.StorageMetaJson),
		InternalSandboxID: row.InternalSandboxID.String,
		UpdatedAt:         d.date(row.UpdatedAt),
	}
	return rec, d.err
}

func shape(cpu, memory, disk int64) types.Shape {
	return types.Shape{
		VCPUs:     uint32(cpu),
		MemoryMiB: uint32(memory),
		DiskMiB:   uint32(disk),
	}
}

func sandbox(row dbgen.Sandbox, err error) (SandboxRecord, error) {
	if err != nil {
		return SandboxRecord{}, dbError(err)
	}
	var d decoder
	view := types.Sandbox{
		ID:        row.ID,
		Namespace: row.Namespace,
		State:     types.SandboxState(row.State),
		Revision:  uint64(row.Revision),
		Source: types.SandboxSource{
			Kind: types.SandboxSourceKind(row.SourceKind),
			ID:   row.SourceID,
		},
		Shape: shape(row.ShapeVcpus, row.ShapeMemoryMib, row.ShapeDiskMib),
		Lifecycle: types.LifecyclePolicy{
			OnExpire:     types.ExpireAction(row.OnExpire),
			AutoRenew:    row.AutoRenew != 0,
			WakeOnAccess: row.WakeOnAccess != 0,
		},
		FailureReason: row.FailureReason,
		ExpiresAt:     d.date(row.ExpiresAt),
		CreatedAt:     d.date(row.CreatedAt),
		UpdatedAt:     d.date(row.UpdatedAt),
	}
	d.json(row.LabelsJson, &view.Labels)
	d.json(row.GuestJson, &view.Guest)
	d.json(row.AllowedHostsJson, &view.AllowedHosts)
	rec := SandboxRecord{
		Sandbox:         view,
		BaseImageDigest: row.BaseImageDigest,
		PendingOp:       PendingOp(row.PendingOp),
		PendingMeta:     d.meta(row.PendingMetaJson),
		SealedBlob:      row.SealedBlob,
		SleepSnapshotID: row.SleepSnapshotID.String,
		TTLSeconds:      uint64(row.TtlSeconds),
	}
	return rec, d.err
}

func instance(row dbgen.Instance, err error) (InstanceRecord, error) {
	if err != nil {
		return InstanceRecord{}, dbError(err)
	}
	var d decoder
	rec := InstanceRecord{
		ID:               row.ID,
		State:            InstanceState(row.State),
		SandboxID:        row.SandboxID.String,
		ImageDigest:      row.ImageDigest,
		SourceSnapshotID: row.SourceSnapshotID.String,
		Shape:            shape(row.ShapeVcpus, row.ShapeMemoryMib, row.ShapeDiskMib),
		CgroupPath:       row.CgroupPath,
		BootID:           row.BootID,
		BackingBytes:     uint64(row.BackingBytes),
		Receipt:          d.meta(row.ReceiptJson),
		CreatedAt:        d.date(row.CreatedAt),
		UpdatedAt:        d.date(row.UpdatedAt),
	}
	return rec, d.err
}
