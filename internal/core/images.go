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
	if err := s.importAllowed(ctx); err != nil {
		return types.Image{}, err
	}
	if parsed.Kind == types.ImportSourceRef {
		return s.importRemoteImage(ctx, parsed.Ref, req.Digest)
	}
	req.Reference = parsed.Path
	key := "path:" + req.Reference
	if req.Digest != "" {
		key = "digest:" + req.Digest
	}
	return s.imports.Do(ctx, key, func(ctx context.Context) (types.Image, error) {
		return s.importImage(ctx, req)
	})
}

func (s *Service) importAllowed(ctx context.Context) error {
	return s.db.ReadTx(ctx, func(r store.Reader) error {
		state, err := r.GetNodeState()
		if err != nil {
			return err
		}
		if state.Draining {
			return types.NewError(types.ErrCodeUnavailable, "import.draining", "", nil)
		}
		return nil
	})
}

func isMissing(err error) bool {
	e, ok := types.AsDomainError(err)
	return ok && e.Code == types.ErrCodeNotFound
}

func (s *Service) existingImage(ctx context.Context, digest string) (types.Image, error) {
	if digest == "" {
		return types.Image{}, nil
	}
	im, err := s.GetImage(ctx, digest)
	if isMissing(err) {
		return types.Image{}, nil
	}
	if err == nil && im.State != types.ImageStateReady {
		return types.Image{}, types.NewError(types.ErrCodeConflict, "import.state", "", nil)
	}
	return im, err
}

func (s *Service) importImage(ctx context.Context, req types.ImportImageRequest) (types.Image, error) {
	if im, err := s.existingImage(ctx, req.Digest); err != nil || im.Digest != "" {
		return im, err
	}
	res, err := s.AcquireCapacityWithPreemption(ctx, types.Capacity{
		DiskBytes: s.cfg.ImageImportReserveBytes,
	})
	if err != nil {
		return types.Image{}, err
	}
	defer s.ledger.Release(res)
	info, err := os.Lstat(req.Reference)
	if err != nil {
		return types.Image{}, types.NewError(types.ErrCodeInvalidInput, "import.source", "", err)
	}
	src := storage.ImportImageRequest{
		Kind:           storage.ImageSourceArchive,
		SourcePath:     req.Reference,
		ExpectedDigest: req.Digest,
	}
	if info.IsDir() {
		src.Kind = storage.ImageSourceLayout
	}
	if err := src.Validate(); err != nil || (!info.IsDir() && !info.Mode().IsRegular()) {
		return types.Image{}, types.NewError(types.ErrCodeInvalidInput, "import.source", "", err)
	}
	// The digest may first be discovered by unpack. Keep newly published layer
	// files protected from collection until their references commit.
	s.images.Lock()
	defer s.images.Unlock()
	if err := s.importAllowed(ctx); err != nil {
		return types.Image{}, err
	}
	if im, err := s.existingImage(ctx, req.Digest); err != nil || im.Digest != "" {
		return im, err
	}
	art, err := s.cfg.Storage.ImportImage(ctx, src)
	if err != nil {
		return types.Image{}, err
	}
	if im, err := s.existingImage(context.WithoutCancel(ctx), art.Digest); err != nil || im.Digest != "" {
		return im, err
	}
	return s.publishImage(ctx, res, art)
}

func (s *Service) publishImage(ctx context.Context, res *Reservation, art storage.ImageArtifact) (types.Image, error) {
	now := s.cfg.Clock()
	meta, err := json.Marshal(art.Meta)
	if err != nil {
		return types.Image{}, err
	}
	rec := store.ImageRecord{
		Image: types.Image{
			Digest:       art.Digest,
			Arch:         art.Arch,
			State:        types.ImageStateReady,
			CreatedAt:    now,
			SizeBytes:    art.SizeBytes,
			DefaultGuest: art.DefaultGuest,
		},
		StorageMeta: meta,
		UpdatedAt:   now,
	}
	if art.Arch != s.cfg.HostArch {
		err = types.NewError(types.ErrCodeIncompatible, "import.arch", "", nil)
	} else {
		err = s.ledger.write(ctx, s.db, res, func(tx store.Tx) error {
			return tx.CreateImage(rec)
		})
	}
	if err == nil {
		return rec.Image, nil
	}
	// Preserve actual occupancy and a retryable deletion target if cleanup fails.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	rec.Image.State = types.ImageStateDeleting
	if saveErr := s.ledger.write(cleanup, s.db, nil, func(tx store.Tx) error {
		return tx.CreateImage(rec)
	}); saveErr != nil {
		return types.Image{}, errors.Join(err, saveErr)
	}
	return types.Image{}, errors.Join(err, s.reclaimImage(cleanup, rec))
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
	s.images.Lock()
	defer s.images.Unlock()
	now := s.cfg.Clock()
	var rec store.ImageRecord
	err := s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		if _, err := tx.MarkImageDeleting(req.Digest, now); err != nil {
			return err
		}
		var err error
		rec, err = tx.GetImage(req.Digest)
		return err
	})
	if err != nil {
		return err
	}
	s.heat.ForgetImage(req.Digest)
	return errors.Join(s.releaseStandby(ctx, req.Digest), s.reclaimImage(ctx, rec))
}

func (s *Service) ReclaimDeletingSources(ctx context.Context) error {
	return errors.Join(s.reclaimSnapshots(ctx), s.reclaimImages(ctx))
}

func (s *Service) reclaimSnapshots(ctx context.Context) error {
	s.snapshots.Lock()
	defer s.snapshots.Unlock()
	var snapshots []store.SnapshotRecord
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		snapshots, err = r.ListDeletingSnapshots()
		return err
	})
	if err != nil {
		return err
	}
	var failures []error
	for _, rec := range snapshots {
		if err := s.reclaimSnapshot(ctx, rec.Snapshot.ID); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Service) reclaimImages(ctx context.Context) error {
	s.images.Lock()
	defer s.images.Unlock()
	var images []store.ImageRecord
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		images, err = r.ListDeletingImages()
		return err
	})
	if err != nil {
		return err
	}
	var failures []error
	for _, rec := range images {
		if err := s.reclaimImage(ctx, rec); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Service) reclaimImage(ctx context.Context, rec store.ImageRecord) error {
	digest := rec.Image.Digest
	var busy bool
	var unused []string
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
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
