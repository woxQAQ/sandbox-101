package image

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/erofs"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/image/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/types"
)

type importAttempt struct {
	options     erofs.ImageImportOptions
	workID      string
	workDir     string
	targetDir   string
	reservation int64
	now         time.Time
}

// Import synchronously materializes an OCI image layout into Silo's sealed
// image catalog. Re-importing an already ready digest with the same layout
// verifies its files and succeeds idempotently.
func (s *Service) Import(ctx context.Context, principal auth.Principal, req types.ImageImport) (types.ImageInfo, error) {
	var empty types.ImageInfo
	if !principal.Root || principal.SandboxID != "" {
		return empty, errs.Fail(auth.ErrForbidden, "image.import")
	}
	if err := s.admissionGate.Check(); err != nil {
		return empty, err
	}
	if !s.lifetime.Begin() {
		return empty, errs.Fail(syncutil.ErrClosing, "image.import")
	}
	defer s.lifetime.End()

	if req.Archive != "" || req.Reference != "" {
		if req.Layout != "" || req.Digest != "" || !filepath.IsAbs(req.Archive) {
			return empty, errs.InvalidInput("image.import", "expected a reference and absolute archive path only")
		}
		return s.importArchive(ctx, req)
	}
	return s.materialize(ctx, req, true)
}

func (s *Service) materialize(ctx context.Context, req types.ImageImport, replaceRef bool) (types.ImageInfo, error) {
	var empty types.ImageInfo
	options, err := erofs.NormalizeImageImportOptions(req)
	if err != nil {
		return empty, errs.Mark(err, ErrInvalid, "image.import.normalize_options")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// A local administrator may have imported this tag while the remote
	// transfer was in flight. Only explicit imports may replace a binding.
	if req.Reference != "" && !replaceRef {
		digest, err := dbgen.New(s.database).ResolveImageReference(ctx, req.Reference)
		if !errors.Is(err, sql.ErrNoRows) {
			return types.ImageInfo{
				Digest: digest,
			}, err
		}
	}
	targetDir, err := Directory(s.directory, options.Digest)
	if err != nil {
		return empty, errs.Mark(err, ErrInvalid, "image.import.target_dir", slog.String("digest", options.Digest))
	}

	// Fast path: already ready.
	if info, ok, err := s.lookupExistingImport(ctx, options, targetDir); err != nil || ok {
		if err == nil && req.Reference != "" {
			err = store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
				return bindReference(ctx, tx, req.Reference, options.Digest)
			})
		}
		return info, err
	}

	plan, err := erofs.ReadImageImportPlan(ctx, s.directory, options)
	if err != nil {
		return empty, errs.Mark(err, ErrIncompatible, "image.import.read_plan", slog.String("digest", options.Digest))
	}

	workID := newWorkID()
	attempt := importAttempt{
		options:     options,
		workID:      workID,
		workDir:     filepath.Join(s.directory, "imports", workID),
		targetDir:   targetDir,
		reservation: options.MaxBytes*4 + options.MaxFiles*8192 + 32<<20,
		now:         time.Now().UTC(),
	}
	if err := s.reserveImport(ctx, attempt); err != nil {
		return empty, err
	}
	if err := s.executeImport(ctx, plan, attempt); err != nil {
		s.cleanupFailedImport(attempt)
		return empty, err
	}

	// Best-effort removal of staging workspace after publication commits.
	_ = storage.SafeRemoveTree(ctx, filepath.Join(s.directory, "imports"), attempt.workDir)

	return types.ImageInfo{
		Digest:    options.Digest,
		Layout:    options.Materialization,
		CreatedAt: attempt.now,
	}, nil
}

func (s *Service) lookupExistingImport(ctx context.Context, options erofs.ImageImportOptions, targetDir string) (types.ImageInfo, bool, error) {
	var empty types.ImageInfo
	row, err := dbgen.New(s.database).GetImage(ctx, options.Digest)
	if errors.Is(err, sql.ErrNoRows) {
		return empty, false, nil
	}
	if err != nil {
		return empty, false, err
	}
	switch row.State {
	case "ready":
		if row.Layout != options.Materialization {
			return empty, false, errs.Fail(ErrConflict, "image.import.layout_conflict",
				slog.String("digest", options.Digest),
				slog.String("existing_layout", row.Layout),
				slog.String("requested_layout", options.Materialization),
			)
		}
		var manifest erofs.ImageManifest
		if err := json.Unmarshal(row.Manifest, &manifest); err != nil {
			return empty, false, err
		}
		if err := VerifyFiles(manifest, targetDir); err != nil {
			return empty, false, err
		}
		createdAt, _ := time.Parse(time.RFC3339Nano, row.CreatedAt)
		return types.ImageInfo{
			Digest:    row.Digest,
			Layout:    row.Layout,
			CreatedAt: createdAt,
		}, true, nil
	default:
		return empty, false, errs.Fail(ErrConflict, "image.import.state_conflict",
			slog.String("digest", options.Digest),
			slog.String("state", row.State),
		)
	}
}

// reserveImport reserves capacity and records importing state before touching disk.
func (s *Service) reserveImport(ctx context.Context, attempt importAttempt) error {
	return store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		freeBytes, err := fsutil.FreeBytes(s.directory)
		if err != nil {
			return err
		}
		if s.hostDiskUsage == nil {
			return errors.New("image service requires HostDiskUsage")
		}
		heldBytes, err := s.hostDiskUsage(ctx, tx)
		if err != nil {
			return err
		}
		if !fsutil.FitsDisk(heldBytes, freeBytes, s.safetyBytes, attempt.reservation) {
			return errs.Fail(ErrCapacityExhausted, "image.import.disk_budget",
				slog.String("digest", attempt.options.Digest),
				slog.Int64("need_bytes", attempt.reservation),
				slog.Int64("free_bytes", freeBytes),
			)
		}
		return store.RequireOne(dbgen.New(tx).InsertImportingImage(ctx, dbgen.InsertImportingImageParams{
			Digest:    attempt.options.Digest,
			Layout:    attempt.options.Materialization,
			WorkDir:   attempt.workDir,
			HostBytes: attempt.reservation,
			CreatedAt: attempt.now.Format(time.RFC3339Nano),
		}))
	})
}

// cleanupFailedImport marks a failed reservation deleting and attempts immediate cleanup.
func (s *Service) cleanupFailedImport(attempt importAttempt) {
	bg := context.Background()
	digest := attempt.options.Digest
	if err := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).MarkImageDeleting(bg, digest)
		return err
	}); err != nil {
		slog.Warn("silo failed to mark aborted image deleting", "digest", digest, errs.LogAttr(err))
	}
	errWork := storage.SafeRemoveTree(bg, filepath.Join(s.directory, "imports"), attempt.workDir)
	errTarget := storage.SafeRemoveTree(bg, filepath.Join(s.directory, "images"), attempt.targetDir)
	if errWork == nil && errTarget == nil {
		if err := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).DeleteImage(bg, digest)
			return err
		}); err != nil {
			slog.Warn("silo failed to delete aborted image row", "digest", digest, errs.LogAttr(err))
		}
	} else if cleanErr := errs.Join("image.import.cleanup", []error{errWork, errTarget}, slog.String("digest", digest)); cleanErr != nil {
		slog.Warn("silo deferred failed image import cleanup", "digest", digest, errs.LogAttr(cleanErr))
	}
}

func (s *Service) executeImport(ctx context.Context, plan erofs.ImageImportPlan, attempt importAttempt) error {
	boundary, err := erofs.PrepareImageImport(s.directory, attempt.workID)
	if err != nil {
		return err
	}
	work := erofs.ImportWork{
		StateRoot:   s.directory,
		OperationID: attempt.workID,
		Plan:        plan,
		Boundary:    boundary,
	}
	if err := work.Stage(ctx); err != nil {
		return err
	}
	layers, err := s.materializeImportLayers(ctx, work, attempt.options)
	if err != nil {
		return err
	}
	proof, err := work.BuildOutput(ctx, layers)
	if err != nil {
		return err
	}
	if err := proof.Verify(ctx, s.directory, filepath.Join(attempt.workDir, "output"), boundary); err != nil {
		return err
	}
	if err := proof.Publish(ctx, s.directory, attempt.workID, boundary); err != nil {
		return err
	}
	finalBytes := fsutil.DirRegularBytes(attempt.targetDir)
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		if err := bindReference(ctx, tx, attempt.options.Reference, attempt.options.Digest); err != nil {
			return err
		}
		return store.RequireOne(dbgen.New(tx).PublishImage(ctx, dbgen.PublishImageParams{
			Manifest:  store.MarshalDoc(proof.Manifest),
			HostBytes: finalBytes,
			Digest:    attempt.options.Digest,
		}))
	})
}

func (s *Service) materializeImportLayers(ctx context.Context, work erofs.ImportWork, options erofs.ImageImportOptions) ([]erofs.ImageLayerProof, error) {
	layers := make([]erofs.ImageLayerProof, 0, len(work.Plan.Layers))
	var usedBytes, usedFiles int64
	for idx := range work.Plan.Layers {
		proof, err := work.MaterializeLayer(ctx, idx, erofs.LayerLimits{
			MaxBytes: options.MaxBytes - usedBytes,
			MaxFiles: options.MaxFiles - usedFiles,
		})
		if err != nil {
			return nil, err
		}
		usedBytes += proof.Bytes
		usedFiles += proof.Entries
		layers = append(layers, proof)
		if proof.Cache != nil {
			if err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
				_, err := dbgen.New(tx).UpsertCache(ctx, dbgen.UpsertCacheParams{
					Builder:   proof.Cache.Cache.Builder,
					DiffID:    proof.Cache.Cache.DiffID,
					Witness:   store.MarshalDoc(*proof.Cache),
					HostBytes: proof.Cache.PhysicalBytes,
				})
				return err
			}); err != nil {
				return nil, err
			}
		}
	}
	return layers, nil
}
