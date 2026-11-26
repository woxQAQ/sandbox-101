package image

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/image/internal/dbgen"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/loom/imageimport"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

// LoadManifest reads the immutable publication in the caller's snapshot and
// verifies that its embedded identity matches the requested digest.
func LoadManifest(ctx context.Context, db store.TransactionalDB, digest string) (host.ImageManifest, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (host.ImageManifest, error) {
		return LoadManifestInTx(ctx, tx, digest)
	})
}

func LoadManifestInTx(ctx context.Context, tx *sql.Tx, digest string) (host.ImageManifest, error) {
	var manifest host.ImageManifest
	q := dbgen.New(tx)
	hash, err := q.PublishedManifestHash(ctx, digest)
	if err != nil {
		return manifest, err
	}
	if err = readManifest(ctx, q, hash, &manifest); err != nil {
		return manifest, err
	}
	if manifest.Digest != digest {
		return manifest, fmt.Errorf("image publication identity changed")
	}
	return manifest, nil
}

func readManifest(ctx context.Context, q *dbgen.Queries, hash string, manifest *host.ImageManifest) error {
	row, err := q.GetManifestDoc(ctx, hash)
	if err != nil {
		return err
	}
	if operation.Digest(row.Manifest) != hash {
		return fmt.Errorf("image manifest changed for %s", hash)
	}
	return json.Unmarshal(row.Manifest, manifest)
}

// PublishManifest saves the sealed image's ordered devices, layers, tools and file digests in the caller's transaction.
func PublishManifest(ctx context.Context, tx *sql.Tx, m host.ImageManifest) error {
	q := dbgen.New(tx)
	hash := operation.Digest(operation.Encode(m))
	if err := retainManifest(ctx, q, hash, m); err != nil {
		return err
	}
	return store.RequireOne(q.PublishImage(ctx, dbgen.PublishImageParams{
		Digest:       m.Digest,
		ManifestHash: hash,
	}))
}

// retainManifest stores the manifest under its content hash. Manifests are
// content-addressed: an existing row with the same hash is the same manifest.
func retainManifest(ctx context.Context, q *dbgen.Queries, hash string, m host.ImageManifest) error {
	doc := operation.Encode(m)
	if operation.Digest(doc) != hash {
		return fmt.Errorf("image manifest identity changed")
	}
	if len(m.Layers) != len(m.DiffIDs) || (m.Layers == nil) != (m.DiffIDs == nil) || m.Files == nil {
		return fmt.Errorf("image manifest lacks paired layer identities or file inventory")
	}
	var existing host.ImageManifest
	switch err := readManifest(ctx, q, hash, &existing); {
	case err == nil:
		return nil
	case err != sql.ErrNoRows:
		return err
	}
	return store.RequireOne(q.InsertManifestDoc(ctx, dbgen.InsertManifestDocParams{
		ManifestHash: hash,
		Digest:       m.Digest,
		Manifest:     doc,
	}))
}

// PublishedDigests enumerates the roots retained by immutable publications.
func PublishedDigests(ctx context.Context, query store.DBTX) ([]string, error) {
	return dbgen.New(query).ListManifestDigests(ctx)
}

func loadManifests(ctx context.Context, query *sql.Tx) ([]host.ImageManifest, error) {
	digests, err := PublishedDigests(ctx, query)
	if err != nil {
		return nil, err
	}
	var manifests []host.ImageManifest
	for _, digest := range digests {
		manifest, err := LoadManifestInTx(ctx, query, digest)
		if err != nil {
			return nil, err
		}
		manifests = append(manifests, manifest)
	}
	return manifests, nil
}

// LoadCacheRecord decodes the returned witness and original funding identity.
// Import history and the independent physical charge are checked separately.
func LoadCacheRecord(ctx context.Context, query store.DBTX, key CacheKey) (Cache, error) {
	row, err := dbgen.New(query).GetCache(ctx, dbgen.GetCacheParams{
		Builder: key.Builder,
		DiffID:  key.DiffID,
	})
	if err != nil {
		return Cache{}, err
	}
	witness, err := decodeCacheWitness(row.Witness, row.WitnessHash)
	return Cache{
		SourceOperation: row.SourceOperationID,
		Witness:         witness,
	}, err
}

func fundedCaches(ctx context.Context, query store.DBTX, operationID string) ([]Cache, error) {
	rows, err := dbgen.New(query).ListFundedCaches(ctx, operationID)
	if err != nil {
		return nil, err
	}
	var caches []Cache
	for _, row := range rows {
		witness, err := decodeCacheWitness(row.Witness, row.WitnessHash)
		if err != nil {
			return nil, err
		}
		caches = append(caches, Cache{
			SourceOperation: row.SourceOperationID,
			Witness:         witness,
		})
	}
	return caches, nil
}

func decodeCacheWitness(doc []byte, hash string) (imageimport.ImageCacheWitness, error) {
	var w imageimport.ImageCacheWitness
	if operation.Digest(doc) != hash {
		return w, fmt.Errorf("cache witness changed")
	}
	if err := json.Unmarshal(doc, &w); err != nil {
		return w, err
	}
	return w, nil
}

// Cache preserves the returned physical witness and its original funding operation.
type Cache struct {
	Witness         imageimport.ImageCacheWitness `json:"witness"`
	SourceOperation string                        `json:"source_operation"`
}

type CacheKey struct {
	Builder string
	DiffID  string
}

// VerifyFiles binds the immutable catalog manifest to the sealed on-disk image.
func VerifyFiles(manifest host.ImageManifest, directory string) error {
	var disk host.ImageManifest
	if err := loom.ReadJSON(filepath.Join(directory, "image.json"), &disk); err != nil {
		return err
	}
	if !reflect.DeepEqual(disk, manifest) {
		return fmt.Errorf("image file manifest differs from frozen catalog")
	}
	return manifest.Verify(directory, manifest.Digest)
}
