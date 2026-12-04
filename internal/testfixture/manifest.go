package testfixture

import (
	"context"
	"testing"

	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// PublishManifest installs a fixture's sealed manifest using the same catalog transaction as the importer.
func PublishManifest(t *testing.T, db store.TransactionalDB, manifest erofs.ImageManifest) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err = image.StageFixtureOccupancy(ctx, tx, manifest); err != nil {
		t.Fatal(err)
	}
	if err = image.PublishManifest(ctx, tx, manifest, image.ImportIntentIdentity{
		OperationID: "fixture:" + manifest.Digest,
		Layout:      "fixture",
		InputHash:   workflow.Digest(workflow.Encode(manifest)),
	}); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
