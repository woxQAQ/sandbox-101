// Package image owns OCI/EROFS image catalog persistence, synchronous import,
// and unreferenced cache/artifact cleanup.
package image

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/erofs"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/image/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/types"
)

// Domain errors describing image catalog import and publication states.
var (
	ErrConflict          = errors.New("image state conflict")
	ErrIncompatible      = errors.New("incompatible image input")
	ErrCapacityExhausted = errors.New("host disk capacity exhausted for image import")
	ErrInvalid           = errors.New("invalid image import parameters")
)

type Dependencies struct {
	Lifetime      *syncutil.Lifetime
	AdmissionGate *syncutil.AdmissionGate
	// HostDiskUsage reports total host disk bytes reserved across active
	// control-plane resources in db. Required by Import.
	HostDiskUsage func(ctx context.Context, db store.DBTX) (int64, error)
}

type Options struct {
	SafetyBytes int64
}

// Service owns synchronous OCI image imports, startup reconciliation of
// interrupted imports, and unreferenced image/cache cleanup.
type Service struct {
	database      store.TransactionalDB
	directory     string
	lifetime      *syncutil.Lifetime
	admissionGate *syncutil.AdmissionGate
	hostDiskUsage func(context.Context, store.DBTX) (int64, error)
	safetyBytes   int64
	mu            sync.Mutex
}

func NewService(state store.Handle, dependencies Dependencies, options Options) *Service {
	return &Service{
		database:      state.Database,
		directory:     state.Directory,
		lifetime:      dependencies.Lifetime,
		admissionGate: dependencies.AdmissionGate,
		hostDiskUsage: dependencies.HostDiskUsage,
		safetyBytes:   options.SafetyBytes,
	}
}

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

	options, err := erofs.NormalizeImageImportOptions(req)
	if err != nil {
		return empty, errs.Mark(err, ErrInvalid, "image.import.normalize_options")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	targetDir, err := Directory(s.directory, options.Digest)
	if err != nil {
		return empty, errs.Mark(err, ErrInvalid, "image.import.target_dir", slog.String("digest", options.Digest))
	}

	// Fast path: already ready.
	if info, ok, err := s.lookupExistingImport(ctx, options, targetDir); err != nil || ok {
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
		freeBytes, err := availableDiskBytes(s.directory)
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
		if !fitsDisk(heldBytes, freeBytes, s.safetyBytes, attempt.reservation) {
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
	finalBytes := dirDiskBytes(attempt.targetDir)
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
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

// ReconcileStartup marks any interrupted importing images as deleting so GC
// cleans up their staging directories and rows.
func (s *Service) ReconcileStartup(ctx context.Context) error {
	return store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).MarkImportingImagesDeleting(ctx)
		return err
	})
}

// CollectResult summarizes candidates, collected, and deferred image GC items.
type CollectResult struct {
	Blocked    bool
	Candidates []types.GCItem
	Collected  []types.GCItem
	Deferred   []types.GCItem
}

// Collect removes deleting images (not in activeDigests) and unreferenced
// layer caches. When dryRun is true it only reports candidates.
func (s *Service) Collect(ctx context.Context, dryRun bool, activeDigests map[string]bool) (CollectResult, error) {
	var out CollectResult
	s.mu.Lock()
	defer s.mu.Unlock()

	deferredDigests, err := s.collectDeletingImages(ctx, dryRun, activeDigests, &out)
	if err != nil {
		return out, err
	}
	// Collect unreferenced layer caches. Both ready images and any deferred
	// deleting images still referenced by live VMs/snapshots retain their layers.
	referencedCaches, blocked, err := s.collectReferencedCaches(ctx, deferredDigests, &out)
	if err != nil || blocked {
		return out, err
	}
	if err := s.collectUnreferencedCaches(ctx, dryRun, referencedCaches, &out); err != nil {
		return out, err
	}
	return out, nil
}

func (s *Service) collectDeletingImages(ctx context.Context, dryRun bool, activeDigests map[string]bool, out *CollectResult) ([]string, error) {
	deleting, err := dbgen.New(s.database).ListImagesByState(ctx, "deleting")
	if err != nil {
		return nil, err
	}
	var deferredDigests []string
	for _, img := range deleting {
		item := types.GCItem{
			Kind: "image",
			ID:   img.Digest,
		}
		if activeDigests[img.Digest] {
			item.Reason = "referenced by active VM or snapshot"
			out.Deferred = append(out.Deferred, item)
			deferredDigests = append(deferredDigests, img.Digest)
			continue
		}
		out.Candidates = append(out.Candidates, item)
		if dryRun {
			continue
		}
		targetDir, dirErr := Directory(s.directory, img.Digest)
		if dirErr == nil {
			dirErr = storage.SafeRemoveTree(ctx, filepath.Join(s.directory, "images"), targetDir)
		}
		if dirErr == nil && img.WorkDir != "" {
			dirErr = storage.SafeRemoveTree(ctx, filepath.Join(s.directory, "imports"), img.WorkDir)
		}
		if dirErr != nil {
			item.Reason = dirErr.Error()
			out.Deferred = append(out.Deferred, item)
			deferredDigests = append(deferredDigests, img.Digest)
			continue
		}
		if delErr := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).DeleteImage(ctx, img.Digest)
			return err
		}); delErr != nil {
			item.Reason = delErr.Error()
			out.Deferred = append(out.Deferred, item)
			deferredDigests = append(deferredDigests, img.Digest)
			continue
		}
		out.Collected = append(out.Collected, item)
	}
	return deferredDigests, nil
}

func (s *Service) collectReferencedCaches(ctx context.Context, deferredDigests []string, out *CollectResult) (map[string]bool, bool, error) {
	readyImages, err := dbgen.New(s.database).ListReadyImages(ctx)
	if err != nil {
		return nil, false, err
	}
	referencedCaches := map[string]bool{}
	for _, img := range readyImages {
		if err := addManifestCaches(referencedCaches, img.Manifest); err != nil {
			// Fail closed: if a ready image's manifest cannot be decoded, skip
			// layer-cache deletion on this sweep rather than deleting live layers.
			slog.Warn("silo skipping layer-cache GC due to corrupt ready image manifest", "image", img.Digest, errs.LogAttr(err))
			out.Blocked = true
			out.Deferred = append(out.Deferred, types.GCItem{
				Kind:   "image_cache",
				ID:     img.Digest,
				Reason: "ready image manifest could not be decoded",
			})
			return nil, true, nil
		}
	}
	for _, digest := range deferredDigests {
		dir, dirErr := Directory(s.directory, digest)
		if dirErr != nil {
			out.Blocked = true
			out.Deferred = append(out.Deferred, types.GCItem{
				Kind:   "image_cache",
				ID:     digest,
				Reason: "deferred active image directory could not be resolved",
			})
			return nil, true, nil
		}
		raw, readErr := os.ReadFile(filepath.Join(dir, "image.json"))
		if readErr != nil {
			// Fail closed: if a deferred active image's manifest cannot be read,
			// skip layer-cache deletion on this sweep rather than removing live layers.
			out.Blocked = true
			out.Deferred = append(out.Deferred, types.GCItem{
				Kind:   "image_cache",
				ID:     digest,
				Reason: "deferred active image manifest could not be read",
			})
			return nil, true, nil
		}
		if err := addManifestCaches(referencedCaches, raw); err != nil {
			out.Blocked = true
			out.Deferred = append(out.Deferred, types.GCItem{
				Kind:   "image_cache",
				ID:     digest,
				Reason: "deferred active image manifest could not be decoded",
			})
			return nil, true, nil
		}
	}
	return referencedCaches, false, nil
}

func addManifestCaches(referenced map[string]bool, raw []byte) error {
	var m erofs.ImageManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return err
	}
	for _, diffID := range m.DiffIDs {
		referenced[m.Builder+"\x00"+diffID] = true
	}
	return nil
}

func (s *Service) collectUnreferencedCaches(ctx context.Context, dryRun bool, referencedCaches map[string]bool, out *CollectResult) error {
	caches, err := dbgen.New(s.database).ListCaches(ctx)
	if err != nil {
		return err
	}
	for _, row := range caches {
		if referencedCaches[row.Builder+"\x00"+row.DiffID] {
			continue
		}
		item := types.GCItem{
			Kind:         "image_cache",
			ID:           row.Builder + ":" + row.DiffID,
			CacheBuilder: row.Builder,
			CacheDiffID:  row.DiffID,
		}
		out.Candidates = append(out.Candidates, item)
		if dryRun {
			continue
		}
		var witness erofs.ImageCacheWitness
		if err := json.Unmarshal(row.Witness, &witness); err == nil && witness.Path != "" {
			if rmErr := storage.SafeRemoveTree(ctx, filepath.Join(s.directory, "layer-cache"), witness.Path); rmErr != nil {
				item.Reason = rmErr.Error()
				out.Deferred = append(out.Deferred, item)
				continue
			}
		}
		if delErr := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).DeleteCache(ctx, dbgen.DeleteCacheParams{
				Builder: row.Builder,
				DiffID:  row.DiffID,
			})
			return err
		}); delErr != nil {
			item.Reason = delErr.Error()
			out.Deferred = append(out.Deferred, item)
			continue
		}
		out.Collected = append(out.Collected, item)
	}
	return nil
}

func newWorkID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return "op-" + hex.EncodeToString(raw[:])
}

func fitsDisk(heldBytes, freeBytes, safetyBytes, needBytes int64) bool {
	return heldBytes <= freeBytes &&
		safetyBytes <= freeBytes-heldBytes &&
		needBytes >= 0 &&
		needBytes <= freeBytes-heldBytes-safetyBytes
}

func availableDiskBytes(path string) (int64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return 0, err
	}
	return int64(stat.Bavail) * int64(stat.Bsize), nil
}

func dirDiskBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, statErr := d.Info(); statErr == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total
}
