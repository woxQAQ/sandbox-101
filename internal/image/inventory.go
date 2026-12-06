package image

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"slices"

	"github.com/woxQAQ/haven/internal/image/internal/dbgen"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func loadImageCache(ctx context.Context, db store.TransactionalDB, builder, diff string) (Cache, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (Cache, error) {
		return loadImageCacheInTx(ctx, tx, builder, diff)
	})
}

func loadImageCacheInTx(ctx context.Context, q *sql.Tx, builder, diff string) (Cache, error) {
	record, err := LoadCacheRecord(ctx, q, CacheKey{
		Builder: builder,
		DiffID:  diff,
	})
	if err != nil {
		return record, err
	}
	if record.Witness.Cache.Builder != builder || record.Witness.Cache.DiffID != diff || record.SourceOperation == "" {
		return record, fmt.Errorf("cache catalog ownership inconsistent")
	}
	source, err := readImageImport(ctx, q, record.SourceOperation)
	if err != nil {
		return record, err
	}
	matched := false
	for _, layer := range source.State.Layers {
		if layer.Cache != nil && reflect.DeepEqual(*layer.Cache, record.Witness) {
			matched = true
			break
		}
	}
	if !matched {
		return record, fmt.Errorf("cache catalog lacks original returned witness")
	}
	count, err := countCacheHostCharge(ctx, q, CacheKey{
		Builder: builder,
		DiffID:  diff,
	}, record.Witness.PhysicalBytes)
	if err != nil {
		return record, err
	}
	if count != 1 {
		return record, fmt.Errorf("cache physical charge missing")
	}
	return record, nil
}

func imageCacheLiveInTx(ctx context.Context, q *sql.Tx, witness erofs.ImageCacheWitness) (bool, error) {
	manifests, err := loadManifests(ctx, q)
	if err != nil {
		return false, err
	}
	for _, manifest := range manifests {
		switch manifest.Layout {
		case erofs.LayeredEROFSLayout:
			if manifest.Builder == witness.Cache.Builder && slices.Contains(manifest.DiffIDs, witness.Cache.DiffID) {
				return true, nil
			}
		case erofs.MergedOCIEROFSLayout, "merged-erofs-v1":
		default:
			return false, fmt.Errorf("unknown published image root format")
		}
	}

	ids, err := dbgen.New(q).ListStepOperations(ctx, "image_import")
	if err != nil {
		return false, err
	}
	for _, id := range ids {
		original, err := readImageImport(ctx, q, id)
		if err != nil {
			return false, err
		}
		if original.Input.Plan == nil || original.Input.Options.Materialization != erofs.LayeredEROFSLayout || original.Input.Plan.Builder != witness.Cache.Builder {
			continue
		}
		rooted := !workflow.IsTerminal(original.Status)
		if original.Status == "failed" {
			count, err := dbgen.New(q).CountPendingCleanupID(ctx, dbgen.CountPendingCleanupIDParams{
				ID:           "image_import:" + id,
				ResourceKind: "image_import",
			})
			if err != nil {
				return false, err
			}
			rooted = count == 1
		}
		if rooted {
			for _, layer := range original.Input.Plan.Layers {
				if layer.DiffID == witness.Cache.DiffID {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

func imageWorkCleanupEligible(source imageImportStep) error {
	if !workflow.IsTerminal(source.Status) || source.Input.Plan == nil || source.State.Boundary == nil {
		return fmt.Errorf("import lacks terminal prepared-work proof")
	}
	if source.Status == "failed" && source.State.FailedPhase == "layer_intent" && source.Input.Options.Materialization == erofs.LayeredEROFSLayout {
		index := len(source.State.Layers)
		if index >= len(source.Input.Plan.Layers) || source.Input.Plan.Layers[index].Cached == nil {
			return fmt.Errorf("unwitnessed layer-cache effect retains import responsibility")
		}
	}
	return nil
}

// Inventory holds the import work and cache facts from one GC read transaction.
type Inventory struct {
	roots      []types.GCRoot
	candidates []types.GCItem
	deferred   []types.GCItem
	caches     []inventoryCache
}

type inventoryCache struct {
	record Cache
	live   bool
}

// ReadInventoryInTx reads import and cache responsibility from the caller's snapshot.
func ReadInventoryInTx(ctx context.Context, tx *sql.Tx) (Inventory, error) {
	var inventory Inventory
	queries := dbgen.New(tx)
	ids, err := queries.ListStepAdmissions(ctx, "image_import")
	if err != nil {
		return Inventory{}, err
	}
	for _, id := range ids {
		source, err := readImageImport(ctx, tx, id)
		if err != nil {
			return Inventory{}, err
		}
		if source.Input.Existing != nil {
			continue
		}
		pending, err := queries.CountPendingCleanupID(ctx, dbgen.CountPendingCleanupIDParams{
			ID:           "image_import:" + id,
			ResourceKind: "image_import",
		})
		if err != nil {
			return Inventory{}, err
		}
		if !workflow.IsTerminal(source.Status) || pending != 0 {
			inventory.roots = append(inventory.roots, types.GCRoot{
				Kind: "import_work",
				ID:   id,
				Path: source.Input.Work,
			})
		}
		if pending == 1 {
			if err = imageWorkCleanupEligible(source); err != nil {
				inventory.deferred = append(inventory.deferred, types.GCItem{
					Kind:   "image_work",
					ID:     id,
					Reason: "import effect lacks complete historical ownership proof",
				})
			} else {
				inventory.candidates = append(inventory.candidates, types.GCItem{
					Kind:  "image_work",
					ID:    id,
					Proof: source.Hash,
				})
			}
		}
	}
	keys, err := queries.ListCacheKeys(ctx)
	if err != nil {
		return Inventory{}, err
	}
	for _, key := range keys {
		record, err := loadImageCacheInTx(ctx, tx, key.Builder, key.DiffID)
		if err != nil {
			return Inventory{}, err
		}
		live, err := imageCacheLiveInTx(ctx, tx, record.Witness)
		if err != nil {
			return Inventory{}, err
		}
		inventory.caches = append(inventory.caches, inventoryCache{
			record: record,
			live:   live,
		})
	}
	return inventory, nil
}

// InventoryReport summarizes verified image roots, collectible candidates, and deferred items.
type InventoryReport struct {
	Roots      []types.GCRoot
	Candidates []types.GCItem
	Deferred   []types.GCItem
	Blocked    bool
}

// Verify checks cache files after the read transaction ends. The caller holds
// the shared image artifacts lock across the read and verification.
func (inventory Inventory) Verify(ctx context.Context, directory string) (InventoryReport, error) {
	out := InventoryReport{
		Roots:      slices.Clone(inventory.roots),
		Candidates: slices.Clone(inventory.candidates),
		Deferred:   slices.Clone(inventory.deferred),
	}
	for _, cache := range inventory.caches {
		if err := ctx.Err(); err != nil {
			return InventoryReport{}, err
		}
		record := cache.record
		key := record.Witness.Cache
		if err := erofs.VerifyCacheWitness(ctx, directory, record.Witness); err != nil {
			out.Blocked = true
			out.Deferred = append(out.Deferred, types.GCItem{
				Kind:   "image_cache",
				ID:     key.Builder + ":" + key.DiffID,
				Reason: "cache historical ownership verification failed",
			})
			continue
		}
		if cache.live {
			out.Roots = append(out.Roots, types.GCRoot{
				Kind: "image_cache",
				ID:   key.Builder + ":" + key.DiffID,
				Path: record.Witness.Path,
			})
		} else {
			out.Candidates = append(out.Candidates, types.GCItem{
				Kind:         "image_cache",
				ID:           key.Builder[7:] + ":" + key.DiffID[7:],
				Proof:        workflow.Digest(workflow.Encode(record)),
				CacheBuilder: key.Builder,
				CacheDiffID:  key.DiffID,
			})
		}
	}
	return out, ctx.Err()
}
