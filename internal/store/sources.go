package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/store/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

func (r reader) GetImage(digest string) (ImageRecord, error) {
	return image(r.q.GetImage(r.ctx, digest))
}

func (r reader) ResolveReadyImageByReference(reference string) (ImageRecord, error) {
	return image(r.q.ResolveReadyImageByReference(r.ctx, reference))
}

func (r reader) ListDeletingImages() ([]ImageRecord, error) {
	rows, err := r.q.ListDeletingImages(r.ctx)
	return records(rows, err, image)
}

func (r reader) GetSnapshot(ns, id string) (SnapshotRecord, error) {
	return snapshot(r.q.GetVisibleSnapshot(r.ctx, dbgen.GetVisibleSnapshotParams{
		Namespace: ns,
		ID:        id,
	}))
}

func (r reader) GetInternalSnapshot(id string) (SnapshotRecord, error) {
	rec, err := snapshot(r.q.GetSnapshotByID(r.ctx, id))
	if err != nil {
		return SnapshotRecord{}, err
	}
	if rec.InternalSandboxID == "" {
		return SnapshotRecord{}, types.NewError(types.ErrCodeNotFound, "store.sleep_snapshot", "", nil)
	}
	return rec, nil
}

func (r reader) ListDeletingSnapshots() ([]SnapshotRecord, error) {
	rows, err := r.q.ListDeletingSnapshots(r.ctx)
	return records(rows, err, snapshot)
}

func (r reader) readyImage(digest string) error {
	row, err := r.q.GetImage(r.ctx, digest)
	if err != nil {
		return dbError(err)
	}
	if types.ImageState(row.State) != types.ImageStateReady {
		return conflict("store.image.state")
	}
	return nil
}

func (t *transaction) CreateImage(rec ImageRecord) error {
	v := rec.Image
	guest, err := json.Marshal(v.DefaultGuest)
	if err != nil {
		return err
	}
	t.capacityDirty = true
	return dbError(t.q.CreateImage(t.ctx, dbgen.CreateImageParams{
		Digest:           v.Digest,
		State:            string(v.State),
		Arch:             v.Arch,
		DefaultGuestJson: string(guest),
		StorageMetaJson:  metadata(rec.StorageMeta),
		SizeBytes:        int64(v.SizeBytes),
		CreatedAt:        stamp(v.CreatedAt),
		UpdatedAt:        stamp(rec.UpdatedAt),
	}))
}

func (t *transaction) EnsureImportingImage(digest string, now time.Time) (ImageRecord, bool, error) {
	rec, err := t.GetImage(digest)
	if errors.Is(err, sql.ErrNoRows) {
		rec = ImageRecord{
			Image: types.Image{
				Digest:    digest,
				State:     types.ImageStateImporting,
				CreatedAt: now,
			},
			UpdatedAt: now,
		}
		if err := t.CreateImage(rec); err != nil {
			return ImageRecord{}, false, err
		}
		return rec, true, nil
	}
	if rec.Image.State == types.ImageStateDeleting {
		return ImageRecord{}, false, conflict("store.image.deleting")
	}
	return rec, false, err
}

func (t *transaction) UpsertImageReference(reference, digest string, now time.Time) error {
	if err := t.readyImage(digest); err != nil {
		return err
	}
	return t.bindReference(reference, digest, now)
}

func (t *transaction) bindReference(reference, digest string, now time.Time) error {
	ref, err := types.ParseImageRef(reference)
	if err != nil || ref.Canonical() != reference {
		return invalid("store.image.reference")
	}
	return dbError(t.q.UpsertImageReference(t.ctx, dbgen.UpsertImageReferenceParams{
		Reference: reference,
		Digest:    digest,
		UpdatedAt: stamp(now),
	}))
}

func (t *transaction) MarkImportingImagesDeleting(now time.Time) (int64, error) {
	n, err := t.q.MarkImportingImagesDeleting(t.ctx, stamp(now))
	return n, dbError(err)
}

func (t *transaction) RecordImportingImage(u ImageReadyUpdate) error {
	t.capacityDirty = true
	return changed(t.q.RecordImportingImage(t.ctx, dbgen.RecordImportingImageParams{
		Digest:          u.Digest,
		StorageMetaJson: metadata(u.StorageMeta),
		SizeBytes:       int64(u.SizeBytes),
		UpdatedAt:       stamp(u.UpdatedAt),
	}))
}

func (t *transaction) MarkImageReady(u ImageReadyUpdate) error {
	guest, err := json.Marshal(u.DefaultGuest)
	if err != nil {
		return err
	}
	t.capacityDirty = true
	err = changed(t.q.MarkImageReady(t.ctx, dbgen.MarkImageReadyParams{
		Digest:           u.Digest,
		Arch:             u.Arch,
		DefaultGuestJson: string(guest),
		StorageMetaJson:  metadata(u.StorageMeta),
		SizeBytes:        int64(u.SizeBytes),
		UpdatedAt:        stamp(u.UpdatedAt),
	}))
	if err != nil || u.Reference == "" {
		return err
	}
	return t.bindReference(u.Reference, u.Digest, u.UpdatedAt)
}

func (r reader) checkImageReferences(digest string) error {
	n, err := r.q.CountActiveSandboxesForImage(r.ctx, digest)
	if err != nil {
		return dbError(err)
	}
	if n > 0 {
		return conflict("store.image.sandboxes")
	}
	n, err = r.q.CountSnapshotsForImage(r.ctx, digest)
	if err != nil {
		return dbError(err)
	}
	if n > 0 {
		return conflict("store.image.snapshots")
	}
	return nil
}

func (t *transaction) MarkImageDeleting(digest string, now time.Time) (int64, error) {
	if _, err := t.GetImage(digest); err != nil {
		return 0, err
	}
	if err := t.checkImageReferences(digest); err != nil {
		return 0, err
	}
	if err := changed(t.q.MarkImageDeleting(t.ctx, dbgen.MarkImageDeletingParams{
		Digest:    digest,
		UpdatedAt: stamp(now),
	})); err != nil {
		return 0, err
	}
	if _, err := t.q.DeleteImageReferencesForDigest(t.ctx, digest); err != nil {
		return 0, dbError(err)
	}
	t.capacityDirty = true
	return t.q.MarkStandbyReleasingForImage(t.ctx, dbgen.MarkStandbyReleasingForImageParams{
		ImageDigest: digest,
		UpdatedAt:   stamp(now),
	})
}

func (t *transaction) DeleteImageRecord(digest string) error {
	if err := t.checkImageReferences(digest); err != nil {
		return err
	}
	n, err := t.CountUnreleasedInstancesForImage(digest)
	if err != nil {
		return err
	}
	if n > 0 {
		return conflict("store.image.instances")
	}
	t.capacityDirty = true
	return changed(t.q.DeleteImageRecord(t.ctx, digest))
}

func (t *transaction) CreateSnapshot(rec SnapshotRecord) error {
	v := rec.Snapshot
	if err := t.readyImage(v.ImageDigest); err != nil {
		return err
	}
	if rec.InternalSandboxID != "" && v.SourceSandboxID != rec.InternalSandboxID {
		return conflict("store.snapshot.owner")
	}
	if v.SourceSandboxID != "" {
		owner, err := t.GetSandbox(v.Namespace, v.SourceSandboxID)
		if err != nil {
			return err
		}
		if owner.BaseImageDigest != v.ImageDigest || owner.Sandbox.Shape != v.Shape {
			return conflict("store.snapshot.source")
		}
	}
	t.capacityDirty = true
	return dbError(t.q.CreateSnapshot(t.ctx, dbgen.CreateSnapshotParams{
		ID:                v.ID,
		Namespace:         v.Namespace,
		State:             string(v.State),
		SourceSandboxID:   v.SourceSandboxID,
		ImageDigest:       v.ImageDigest,
		ShapeVcpus:        int64(v.Shape.VCPUs),
		ShapeMemoryMib:    int64(v.Shape.MemoryMiB),
		ShapeDiskMib:      int64(v.Shape.DiskMiB),
		CompatFingerprint: v.CompatFingerprint,
		StorageMetaJson:   metadata(rec.StorageMeta),
		SizeBytes:         int64(v.SizeBytes),
		InternalSandboxID: optional(rec.InternalSandboxID),
		CreatedAt:         stamp(v.CreatedAt),
		UpdatedAt:         stamp(rec.UpdatedAt),
	}))
}

func (t *transaction) MarkSnapshotReady(u SnapshotReadyUpdate) error {
	t.capacityDirty = true
	return changed(t.q.MarkSnapshotReady(t.ctx, dbgen.MarkSnapshotReadyParams{
		ID:                u.ID,
		CompatFingerprint: u.CompatFingerprint,
		StorageMetaJson:   metadata(u.StorageMeta),
		SizeBytes:         int64(u.SizeBytes),
		UpdatedAt:         stamp(u.UpdatedAt),
	}))
}

func (r reader) checkSnapshotOwners(id string) error {
	n, err := r.q.CountActiveSandboxesForSnapshot(r.ctx, id)
	if err != nil {
		return dbError(err)
	}
	if n > 0 {
		return conflict("store.snapshot.sandboxes")
	}
	return nil
}

func (r reader) checkSnapshotReferences(id string) error {
	if err := r.checkSnapshotOwners(id); err != nil {
		return err
	}
	n, err := r.CountUnreleasedInstancesForSnapshot(id)
	if err != nil {
		return err
	}
	if n > 0 {
		return conflict("store.snapshot.instances")
	}
	return nil
}

func (t *transaction) MarkSnapshotDeleting(ns, id string, now time.Time) error {
	if _, err := t.GetSnapshot(ns, id); err != nil {
		return err
	}
	if err := t.checkSnapshotReferences(id); err != nil {
		return err
	}
	return changed(t.q.MarkVisibleSnapshotDeleting(t.ctx, dbgen.MarkVisibleSnapshotDeletingParams{
		Namespace: ns,
		ID:        id,
		UpdatedAt: stamp(now),
	}))
}

func (t *transaction) MarkInternalSnapshotDeleting(id string, now time.Time) error {
	if _, err := t.GetInternalSnapshot(id); err != nil {
		return err
	}
	// Resume detaches the sleep snapshot while its derived instance may
	// still exist. Only physical removal waits for that instance to release.
	if err := t.checkSnapshotOwners(id); err != nil {
		return err
	}
	return changed(t.q.MarkInternalSnapshotDeleting(t.ctx, dbgen.MarkInternalSnapshotDeletingParams{
		ID:        id,
		UpdatedAt: stamp(now),
	}))
}

func (t *transaction) DeleteSnapshotRecord(id string) error {
	if err := t.checkSnapshotReferences(id); err != nil {
		return err
	}
	t.capacityDirty = true
	return changed(t.q.DeleteSnapshotRecord(t.ctx, id))
}
