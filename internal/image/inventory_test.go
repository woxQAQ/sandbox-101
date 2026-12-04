package image_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/internal/testapp"
)

func TestInventoryVerifiesCacheAfterTransaction(t *testing.T) {
	service, failed := testapp.FailedCachedImport(t, nil)
	ctx := t.Context()
	directory := service.State.Directory()
	tx, err := service.State.Database().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = tx.Rollback()
	}()
	// Only this transaction sees the failed import relinquish the layer.
	if _, err = tx.ExecContext(ctx, `UPDATE operation_steps SET cleanup_status='done'
		WHERE operation_id=? AND step_key='image_import' AND cleanup_status='pending'`, failed.ID); err != nil {
		t.Fatal(err)
	}
	var builder, diffID string
	if err = tx.QueryRowContext(ctx, `SELECT builder,diff_id FROM image_caches WHERE source_operation_id=?`, failed.ID).Scan(&builder, &diffID); err != nil {
		t.Fatal(err)
	}
	cacheDir := filepath.Dir(filepath.Join(directory, erofs.LayerRelativePath(builder, diffID)))
	if err = os.Rename(cacheDir, cacheDir+".saved"); err != nil {
		t.Fatal(err)
	}
	inventory, err := image.ReadInventoryInTx(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	roots, candidates, deferred, blocked, err := inventory.Verify(ctx, directory)
	if err != nil || !blocked || len(roots) != 0 || len(candidates) != 0 || len(deferred) != 1 || deferred[0].Kind != "image_cache" || deferred[0].ID != builder+":"+diffID {
		t.Fatal("missing layer must block collection", roots, candidates, deferred, blocked, err)
	}
	if err = os.Rename(cacheDir+".saved", cacheDir); err != nil {
		t.Fatal(err)
	}
	roots, candidates, deferred, blocked, err = inventory.Verify(ctx, directory)
	if err != nil || blocked || len(roots) != 0 || len(deferred) != 0 || len(candidates) != 1 {
		t.Fatal("restored layer must use the captured liveness", roots, candidates, deferred, blocked, err)
	}
	candidate := candidates[0]
	if candidate.Kind != "image_cache" || candidate.CacheBuilder != builder || candidate.CacheDiffID != diffID || candidate.Proof == "" {
		t.Fatal("candidate lost its frozen cache identity", candidate)
	}
}
