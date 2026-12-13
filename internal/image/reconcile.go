package image

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/erofs"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/internal/image/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// ReconcileStartup runs before admission. Reclaim abandoned downloads and
// archives, then mark interrupted materializations for GC.
func (s *Service) ReconcileStartup(ctx context.Context) error {
	s.reconcileStaging(ctx)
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
