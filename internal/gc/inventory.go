package gc

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/woxQAQ/haven/internal/gc/internal/dbgen"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/supply"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// inventoryMaterials holds the database evidence needed for filesystem checks
// and the raw capture candidates that follow the sorted batch.
type inventoryMaterials struct {
	restoreChecks []restoreHostCheck
	manifests     []erofs.ImageManifest
	images        image.Inventory
	rawCandidates []types.GCItem
	rawDeferred   []types.GCItem
}

func (c *Collector) inventory(ctx context.Context) (types.GCReport, error) {
	report := types.GCReport{
		StartedAt:  time.Now().UTC(),
		Roots:      []types.GCRoot{},
		Candidates: []types.GCItem{},
		Collected:  []types.GCItem{},
		Deferred:   []types.GCItem{},
	}
	materials, err := store.WithReadTx(ctx, c.store.Database, func(tx *sql.Tx) (inventoryMaterials, error) {
		return c.readInventory(ctx, tx, &report)
	})
	if err != nil {
		return report, err
	}
	materials.verifyRestoreHosts(c.proofs, &report)
	if err := materials.verify(ctx, c.store.Directory, &report); err != nil {
		return report, err
	}
	sort.Slice(report.Candidates, func(i, j int) bool {
		left, right := report.Candidates[i], report.Candidates[j]
		if left.Kind != right.Kind {
			return left.Kind < right.Kind
		}
		return left.ID < right.ID
	})
	report.Candidates = append(report.Candidates, materials.rawCandidates...)
	report.Deferred = append(report.Deferred, materials.rawDeferred...)
	report.FinishedAt = time.Now().UTC()
	return report, ctx.Err()
}

func (c *Collector) readInventory(ctx context.Context, tx *sql.Tx, report *types.GCReport) (inventoryMaterials, error) {
	var materials inventoryMaterials
	graphDeferred, err := c.graphFence(ctx, tx, &materials)
	if err != nil {
		return materials, err
	}
	report.Deferred = append(report.Deferred, graphDeferred...)
	report.Blocked = len(graphDeferred) != 0
	if err := c.fault("gc_inventory_after_graph_read"); err != nil {
		return materials, err
	}
	addRoot := func(kind, id, path string) {
		report.Roots = append(report.Roots, types.GCRoot{
			Kind: kind,
			ID:   id,
			Path: path,
		})
	}
	digests, err := image.PublishedDigests(ctx, tx)
	if err != nil {
		return materials, err
	}
	for _, digest := range digests {
		name, err := erofs.SHAName(digest)
		if err != nil {
			return materials, err
		}
		manifest, err := image.LoadManifestInTx(ctx, tx, digest)
		if err != nil {
			return materials, err
		}
		materials.manifests = append(materials.manifests, manifest)
		addRoot("image", digest, filepath.Join(c.store.Directory, "images", name))
		for _, artifact := range manifest.Artifacts {
			addRoot("image_artifact", artifact.SHA256, filepath.Join(c.store.Directory, artifact.Path))
		}
	}
	entries, inventoryErr := machine.VMRoots(ctx, tx, c.store.Directory)
	for _, item := range entries {
		if !item.Consistent {
			report.Blocked = true
			report.Deferred = append(report.Deferred, types.GCItem{
				Kind:   "vm",
				ID:     item.ID,
				Reason: "current VM root identity inconsistent",
			})
		}
		addRoot("vm", item.ID, item.Directory)
	}
	if inventoryErr != nil {
		return materials, inventoryErr
	}
	queries := dbgen.New(tx)
	controls, err := queries.ListGCStepInputs(ctx)
	if err != nil {
		return materials, err
	}
	for _, item := range controls {
		valid := workflow.Digest(item.Input) == item.InputHash
		if item.Action == "resource_link" {
			_, _, lookup := machine.LoadChildOperationInTx(ctx, tx, item.OperationID, strings.TrimPrefix(item.StepKey, "link:"))
			valid = lookup == nil
		} else if item.StepKey == "resource" {
			_, lookup := machine.LoadResourceStep(ctx, tx, item.OperationID)
			valid = lookup == nil
		} else if item.StepKey == "warm_claim" {
			lookup := supply.ValidateWarmClaimInTx(ctx, tx, item.OperationID)
			valid = lookup == nil
		}
		if !valid {
			report.Blocked = true
			report.Deferred = append(report.Deferred, types.GCItem{
				Kind:   "step",
				ID:     item.OperationID,
				Reason: "immutable step checksum inconsistent",
			})
		}
		if !workflow.IsTerminal(item.Status) && item.Status != "blocked" {
			addRoot("unresolved_step", item.OperationID, "")
		}
	}
	failed, err := queries.ListFailedSupplySteps(ctx)
	if err != nil {
		return materials, err
	}
	for _, failure := range failed {
		id := failure.OperationID
		original, err := supply.LoadSupply(ctx, tx, id)
		if err != nil {
			return materials, err
		}
		pending, err := queries.CountPendingOwnedCleanup(ctx, dbgen.CountPendingOwnedCleanupParams{
			ID:           "supply:" + id,
			OperationID:  id,
			ResourceKind: "supply",
		})
		if err != nil {
			return materials, err
		}
		if pending == 1 {
			report.Candidates = append(report.Candidates, types.GCItem{
				Kind:     "supply",
				ID:       id,
				TenantID: original.Input.Spec.TenantID,
				Proof:    original.Hash,
			})
		}
	}
	warmCandidates, err := supply.ObsoleteWarmCandidates(ctx, tx, c.warmTargets)
	report.Candidates = append(report.Candidates, warmCandidates...)
	if err != nil {
		return materials, err
	}
	if err := c.inventorySnapshots(ctx, tx, report); err != nil {
		return materials, err
	}
	if err := c.inventoryCredentials(ctx, tx, report.StartedAt, report); err != nil {
		return materials, err
	}
	materials.images, err = image.ReadInventoryInTx(ctx, tx)
	if err != nil {
		return materials, err
	}
	materials.rawCandidates, materials.rawDeferred, err = rawCandidates(ctx, tx)
	return materials, err
}

func (materials inventoryMaterials) verify(ctx context.Context, directory string, report *types.GCReport) error {
	known := map[string]bool{}
	for _, manifest := range materials.manifests {
		if err := image.VerifyFiles(manifest, filepath.Join(directory, "images", strings.TrimPrefix(manifest.Digest, "sha256:"))); err != nil {
			report.Blocked = true
			report.Deferred = append(report.Deferred, types.GCItem{
				Kind:   "image",
				ID:     manifest.Digest,
				Reason: "published image root could not be verified",
			})
		}
		for _, artifact := range manifest.Artifacts {
			if artifact.Role == "layer" {
				known[filepath.Dir(filepath.Join(directory, artifact.Path))] = true
			}
		}
	}
	imageReport, err := materials.images.Verify(ctx, directory)
	if err != nil {
		return err
	}
	report.Roots = append(report.Roots, imageReport.Roots...)
	report.Candidates = append(report.Candidates, imageReport.Candidates...)
	report.Deferred = append(report.Deferred, imageReport.Deferred...)
	report.Blocked = report.Blocked || imageReport.Blocked
	for _, root := range report.Roots {
		if root.Path != "" {
			known[filepath.Clean(root.Path)] = true
		}
	}
	for _, candidate := range imageReport.Candidates {
		if candidate.Kind == "image_cache" {
			known[filepath.Join(directory, filepath.Dir(erofs.LayerRelativePath(candidate.CacheBuilder, candidate.CacheDiffID)))] = true
		}
	}
	return inspectDirectories(directory, known, report)
}

func inspectDirectories(directory string, known map[string]bool, report *types.GCReport) error {
	for _, base := range []string{
		"vms",
		"snapshots",
		"images",
		"imports",
		"layer-cache",
	} {
		basePath := filepath.Join(directory, base)
		entries, err := os.ReadDir(basePath)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			path := filepath.Join(basePath, entry.Name())
			if known[path] {
				continue
			}
			if base == "layer-cache" {
				// Listing is diagnostic only. Unknown cache children never acquire
				// collection authority from their names or materialized contents.
				dir, openErr := storage.OpenCaptureDir(path)
				if openErr != nil {
					report.Deferred = append(report.Deferred, types.GCItem{
						Kind:   "unknown_artifact",
						ID:     path,
						Reason: "cache builder directory could not be safely inspected",
					})
					continue
				}
				children, readErr := dir.ReadDir(-1)
				closeErr := dir.Close()
				if err := errors.Join(readErr, closeErr); err != nil {
					return err
				}
				for _, child := range children {
					candidate := filepath.Join(path, child.Name())
					if !known[candidate] {
						report.Deferred = append(report.Deferred, types.GCItem{
							Kind:   "unknown_artifact",
							ID:     candidate,
							Reason: "no exact durable cache collection authority",
						})
					}
				}
				continue
			}
			report.Deferred = append(report.Deferred, types.GCItem{
				Kind:   "unknown_artifact",
				ID:     path,
				Reason: "no exact durable collection authority",
			})
		}
	}
	if _, err := os.Lstat(filepath.Join(directory, "RECOVERY_REVIEWED.json")); err == nil {
		report.Blocked = true
		report.Deferred = append(report.Deferred, types.GCItem{
			Kind:   "recovery",
			ID:     "reviewed",
			Reason: "review does not prove complete ownership history",
		})
	} else if !os.IsNotExist(err) {
		return err
	}
	return nil
}
