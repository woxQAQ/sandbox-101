package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func (s *Service) ImportImage(ctx context.Context, req types.ImportImageRequest) (types.Image, error) {
	if err := req.Validate(); err != nil {
		return types.Image{}, types.NewError(types.ErrCodeInvalidInput, "import", "", err)
	}
	parsed, err := types.ParseImportSource(req.Reference)
	if err != nil {
		return types.Image{}, types.NewError(types.ErrCodeInvalidInput, "import", "", err)
	}
	if err := s.db.ReadTx(ctx, checkDraining); err != nil {
		return types.Image{}, err
	}
	if parsed.Kind == types.ImportSourceRef {
		return s.pullImage(ctx, "", parsed.Ref, req.Digest)
	}
	key := "path:" + parsed.Path + "\x00" + req.Digest
	return s.imports.Do(ctx, key, func(ctx context.Context) (types.Image, error) {
		info, err := os.Lstat(parsed.Path)
		if err != nil || (!info.IsDir() && !info.Mode().IsRegular()) {
			return types.Image{}, types.NewError(types.ErrCodeInvalidInput, "import.source", "", err)
		}
		src := storage.ImportImageRequest{
			Kind:           storage.ImageSourceArchive,
			SourcePath:     parsed.Path,
			ExpectedDigest: req.Digest,
		}
		if info.IsDir() {
			src.Kind = storage.ImageSourceLayout
		}
		return s.importDigest(ctx, src, "")
	})
}

func isMissing(err error) bool {
	e, ok := types.AsDomainError(err)
	return ok && e.Code == types.ErrCodeNotFound
}

type imageImport struct {
	source      storage.ImportImageRequest
	reference   string
	reservation *Reservation
	staged      *storage.StagedImage
	artifact    storage.ImageArtifact
	row         store.ImageRecord
}

func (s *Service) importDigest(ctx context.Context, src storage.ImportImageRequest, ref string) (types.Image, error) {
	job := &imageImport{
		source:    src,
		reference: ref,
	}
	if src.ExpectedDigest == "" {
		// Unpinned local input reveals its identity only after offline unpack.
		if err := s.stageImport(ctx, job); err != nil {
			job.release(s.ledger)
			return types.Image{}, err
		}
		job.source.ExpectedDigest = job.artifact.Digest
	}
	im, owner, err := s.imports.join(ctx, "digest:"+job.source.ExpectedDigest, func(shared context.Context) (types.Image, error) {
		defer job.release(s.ledger)
		return s.materialize(shared, job)
	})
	if !owner && job.reservation != nil {
		job.release(s.ledger)
	}
	if err != nil || ref == "" || owner {
		return im, err
	}
	// Another canonical name won the digest flight. Its own binding was
	// committed with the image; attach this alias only while it is still ready.
	err = s.db.WriteTx(ctx, func(tx store.Tx) error {
		return tx.UpsertImageReference(ref, im.Digest, s.cfg.Clock())
	})
	return im, err
}

func (job *imageImport) release(ledger *CapacityLedger) {
	if job.staged != nil {
		_ = job.staged.Abort()
	}
	ledger.Release(job.reservation)
}

func (s *Service) stageImport(ctx context.Context, job *imageImport) error {
	res, err := s.AcquireCapacityWithPreemption(ctx, types.Capacity{
		DiskBytes: s.cfg.ImageImportReserveBytes,
	})
	if err != nil {
		return err
	}
	job.reservation = res
	if importer, ok := s.cfg.Storage.(storage.StagedImageImporter); ok {
		job.staged, err = importer.StageImage(ctx, job.source)
		if err == nil {
			job.artifact = job.staged.Artifact
		}
	} else {
		job.artifact, err = s.cfg.Storage.ImportImage(ctx, job.source)
	}
	return err
}

func (s *Service) materialize(ctx context.Context, job *imageImport) (types.Image, error) {
	digest := job.source.ExpectedDigest
	now := s.cfg.Clock()
	err := s.db.WriteTx(ctx, func(tx store.Tx) error {
		if err := checkDraining(tx); err != nil {
			return err
		}
		var err error
		job.row, _, err = tx.EnsureImportingImage(digest, now)
		if err == nil && job.row.Image.State == types.ImageStateReady && job.reference != "" {
			return tx.UpsertImageReference(job.reference, digest, now)
		}
		return err
	})
	if err != nil || job.row.Image.State == types.ImageStateReady {
		return job.row.Image, err
	}
	if job.reservation == nil {
		if err := s.stageImport(ctx, job); err != nil {
			return types.Image{}, s.failImport(ctx, job, err)
		}
	}
	art := job.artifact
	if art.Digest != digest {
		return types.Image{}, s.failImport(ctx, job, types.NewError(types.ErrCodeInvalidInput, "import.digest", "", nil))
	}
	if art.Arch != s.cfg.HostArch {
		return types.Image{}, s.failImport(ctx, job, types.NewError(types.ErrCodeIncompatible, "import.arch", "", nil))
	}
	if err := s.publishImage(ctx, job); err != nil {
		return types.Image{}, s.failImport(ctx, job, err)
	}
	return job.row.Image, nil
}

func (job *imageImport) update(now time.Time) (store.ImageReadyUpdate, error) {
	art := job.artifact
	meta, err := json.Marshal(art.Meta)
	return store.ImageReadyUpdate{
		Digest:       job.source.ExpectedDigest,
		Reference:    job.reference,
		StorageMeta:  meta,
		Arch:         art.Arch,
		DefaultGuest: art.DefaultGuest,
		SizeBytes:    art.SizeBytes,
		UpdatedAt:    now,
	}, err
}

func (s *Service) publishImage(ctx context.Context, job *imageImport) error {
	update, err := job.update(s.cfg.Clock())
	if err != nil {
		return err
	}
	s.images.Lock()
	defer s.images.Unlock()
	// Persist the inventory before linking even the first shared device. A
	// crash at any later point leaves enough information for startup cleanup.
	if err := s.ledger.write(ctx, s.db, job.reservation, func(tx store.Tx) error {
		if err := checkDraining(tx); err != nil {
			return err
		}
		return tx.RecordImportingImage(update)
	}); err != nil {
		return err
	}
	if job.staged != nil {
		if _, err := job.staged.Commit(ctx); err != nil {
			return err
		}
	}
	return s.db.WriteTx(ctx, func(tx store.Tx) error {
		if err := tx.MarkImageReady(update); err != nil {
			return err
		}
		var err error
		job.row, err = tx.GetImage(update.Digest)
		return err
	})
}

func (s *Service) failImport(ctx context.Context, job *imageImport, cause error) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	now := s.cfg.Clock()
	update, err := job.update(now)
	if err != nil {
		return errors.Join(cause, err)
	}
	err = s.ledger.write(cleanup, s.db, nil, func(tx store.Tx) error {
		// A one-step importer may already have installed an artifact whose
		// actual size exceeds its reservation. Charge it until removal succeeds.
		if job.staged == nil && job.artifact.Digest == update.Digest {
			if err := tx.RecordImportingImage(update); err != nil {
				return err
			}
		}
		_, err := tx.MarkImageDeleting(update.Digest, now)
		return err
	})
	if err != nil {
		return errors.Join(cause, err)
	}
	return errors.Join(cause, s.reclaimImage(cleanup, update.Digest))
}

func (s *Service) GetImage(ctx context.Context, digest string) (types.Image, error) {
	var rec store.ImageRecord
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		rec, err = r.GetImage(digest)
		return err
	})
	return rec.Image, err
}

func (s *Service) ListImages(ctx context.Context, req types.ListImagesRequest) (types.ListImagesResponse, error) {
	var out types.ListImagesResponse
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		rows, next, err := r.ListImages(req)
		if err != nil {
			return err
		}
		out.Images = make([]types.Image, len(rows))
		out.NextCursor = next
		for i, rec := range rows {
			out.Images[i] = rec.Image
		}
		return nil
	})
	return out, err
}

func (s *Service) DeleteImage(ctx context.Context, req types.DeleteImageRequest) error {
	if err := req.Validate(); err != nil {
		return types.NewError(types.ErrCodeInvalidInput, "delete.image", "", err)
	}
	now := s.cfg.Clock()
	err := s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		im, err := tx.GetImage(req.Digest)
		if err != nil {
			return err
		}
		if im.Image.State != types.ImageStateReady {
			return types.NewError(types.ErrCodeConflict, "delete.image", "", nil)
		}
		_, err = tx.MarkImageDeleting(req.Digest, now)
		return err
	})
	if err != nil {
		return err
	}
	s.heat.ForgetImage(req.Digest)
	return errors.Join(s.releaseStandby(ctx, req.Digest), s.reclaimImage(ctx, req.Digest))
}

func (s *Service) ReclaimDeletingSources(ctx context.Context) error {
	return errors.Join(s.reclaimSnapshots(ctx), s.reclaimImages(ctx))
}

func reclaimDeleting[T any](
	ctx context.Context,
	db *store.Store,
	list func(store.Reader) ([]T, error),
	reclaim func(context.Context, T) error,
) error {
	var records []T
	err := db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		records, err = list(r)
		return err
	})
	if err != nil {
		return err
	}
	var failures []error
	for _, rec := range records {
		if err := reclaim(ctx, rec); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Service) reclaimSnapshots(ctx context.Context) error {
	s.snapshots.Lock()
	defer s.snapshots.Unlock()
	return reclaimDeleting(ctx, s.db, store.Reader.ListDeletingSnapshots, func(ctx context.Context, rec store.SnapshotRecord) error {
		return s.reclaimSnapshot(ctx, rec.Snapshot.ID)
	})
}

func (s *Service) reclaimImages(ctx context.Context) error {
	return reclaimDeleting(ctx, s.db, store.Reader.ListDeletingImages, func(ctx context.Context, rec store.ImageRecord) error {
		return s.reclaimImage(ctx, rec.Image.Digest)
	})
}

func (s *Service) reclaimImage(ctx context.Context, digest string) error {
	// Standby teardown and the periodic sweep may race. Recheck the row
	// under the publication lock in case the digest has been re-imported.
	s.images.Lock()
	defer s.images.Unlock()
	var busy bool
	var unused []string
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		rec, err := r.GetImage(digest)
		if isMissing(err) || (err == nil && rec.Image.State != types.ImageStateDeleting) {
			busy = true
			return nil
		}
		if err != nil {
			return err
		}
		n, err := r.CountUnreleasedInstancesForImage(digest)
		if err != nil {
			return err
		}
		busy = n > 0
		if busy {
			return nil
		}
		rows, _, err := r.ListImages(types.ListImagesRequest{})
		if err != nil {
			return err
		}
		unused, err = unusedLayers(rec, rows)
		return err
	})
	if err != nil || busy {
		return err
	}
	if err := s.cfg.Storage.RemoveImage(ctx, digest, unused); err != nil {
		return err
	}
	return s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		return tx.DeleteImageRecord(digest)
	})
}

func unusedLayers(target store.ImageRecord, all []store.ImageRecord) ([]string, error) {
	used := make(map[string]bool)
	for _, row := range all {
		if row.Image.Digest == target.Image.Digest {
			continue
		}
		var meta storage.ImageStorageMeta
		if err := json.Unmarshal(row.StorageMeta, &meta); err != nil {
			return nil, err
		}
		for _, layer := range meta.Layers {
			used[layer.DiffID] = true
		}
	}
	var meta storage.ImageStorageMeta
	if err := json.Unmarshal(target.StorageMeta, &meta); err != nil {
		return nil, err
	}
	var unused []string
	for _, layer := range meta.Layers {
		if !used[layer.DiffID] {
			unused = append(unused, layer.DiffID)
			used[layer.DiffID] = true
		}
	}
	return unused, nil
}
