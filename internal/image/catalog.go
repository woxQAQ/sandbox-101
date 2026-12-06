package image

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/image/internal/dbgen"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// Directory resolves the canonical on-disk directory under stateDir for a sha256 image digest.
func Directory(stateDir, digest string) (string, error) {
	name, err := erofs.SHAName(digest)
	if err != nil {
		return "", err
	}
	return filepath.Join(stateDir, "images", name), nil
}

// VerifyManifestFiles resolves manifest's sealed image directory under stateDir
// and verifies every manifest file digest on disk.
func VerifyManifestFiles(manifest erofs.ImageManifest, stateDir string) error {
	dir, err := Directory(stateDir, manifest.Digest)
	if err != nil {
		return err
	}
	return VerifyFiles(manifest, dir)
}

// LoadVerifiedManifest reads the immutable published manifest for digest and verifies
// its sealed on-disk files under stateDir before returning it.
func LoadVerifiedManifest(ctx context.Context, db store.TransactionalDB, stateDir, digest string) (erofs.ImageManifest, error) {
	manifest, err := LoadManifest(ctx, db, digest)
	if err != nil {
		return erofs.ImageManifest{}, err
	}
	if err = VerifyManifestFiles(manifest, stateDir); err != nil {
		return erofs.ImageManifest{}, err
	}
	return manifest, nil
}

// LoadManifest reads the immutable publication in the caller's snapshot and
// verifies that its embedded identity matches the requested digest.
func LoadManifest(ctx context.Context, db store.TransactionalDB, digest string) (erofs.ImageManifest, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (erofs.ImageManifest, error) {
		return LoadManifestInTx(ctx, tx, digest)
	})
}

func LoadManifestInTx(ctx context.Context, tx *sql.Tx, digest string) (erofs.ImageManifest, error) {
	var manifest erofs.ImageManifest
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

func readManifest(ctx context.Context, q *dbgen.Queries, hash string, manifest *erofs.ImageManifest) error {
	row, err := q.GetManifestDoc(ctx, hash)
	if err != nil {
		return err
	}
	if workflow.Digest(row.Manifest) != hash {
		return fmt.Errorf("image manifest changed for %s", hash)
	}
	return json.Unmarshal(row.Manifest, manifest)
}

// ImportIntentIdentity fixes the import occupancy that a publication claims.
type ImportIntentIdentity struct {
	OperationID string
	Layout      string
	InputHash   string
}

// PublishManifest replaces one digest's import occupancy with the sealed
// image's ordered devices, layers, tools and file digests in the caller's
// transaction. The occupancy identity guards the single-row handover.
func PublishManifest(ctx context.Context, tx *sql.Tx, m erofs.ImageManifest, intent ImportIntentIdentity) error {
	doc := workflow.Encode(m)
	hash := workflow.Digest(doc)
	if hash == "" || hash != workflow.Digest(doc) {
		return fmt.Errorf("image manifest identity changed")
	}
	if len(m.Layers) != len(m.DiffIDs) || (m.Layers == nil) != (m.DiffIDs == nil) || m.Files == nil {
		return fmt.Errorf("image manifest lacks paired layer identities or file inventory")
	}
	if m.Digest == "" || intent.OperationID == "" || intent.Layout == "" || intent.InputHash == "" {
		return fmt.Errorf("image publication lacks its import occupancy identity")
	}
	return store.RequireOne(dbgen.New(tx).PublishImage(ctx, dbgen.PublishImageParams{
		Digest:       m.Digest,
		ManifestHash: hash,
		Manifest:     doc,
		OperationID: sql.NullString{
			String: intent.OperationID,
			Valid:  true,
		},
		InputHash: intent.InputHash,
		Layout:    intent.Layout,
	}))
}

// StageFixtureOccupancy installs an import occupancy for a fixture publication.
// It is consumed only by internal/testfixture but must live here: it writes
// through the package's internal dbgen, which cannot be imported from outside
// the image package tree.
func StageFixtureOccupancy(ctx context.Context, tx *sql.Tx, m erofs.ImageManifest) error {
	return store.RequireOne(dbgen.New(tx).InsertImportIntent(ctx, dbgen.InsertImportIntentParams{
		Digest: m.Digest,
		OperationID: sql.NullString{
			String: "fixture:" + m.Digest,
			Valid:  true,
		},
		Layout:    "fixture",
		InputHash: workflow.Digest(workflow.Encode(m)),
	}))
}

// PublishedDigests enumerates the roots retained by immutable publications.
func PublishedDigests(ctx context.Context, query store.DBTX) ([]string, error) {
	return dbgen.New(query).ListManifestDigests(ctx)
}

func loadManifests(ctx context.Context, query *sql.Tx) ([]erofs.ImageManifest, error) {
	digests, err := PublishedDigests(ctx, query)
	if err != nil {
		return nil, err
	}
	var manifests []erofs.ImageManifest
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

func decodeCacheWitness(doc []byte, hash string) (erofs.ImageCacheWitness, error) {
	var w erofs.ImageCacheWitness
	if workflow.Digest(doc) != hash {
		return w, fmt.Errorf("cache witness changed")
	}
	if err := json.Unmarshal(doc, &w); err != nil {
		return w, err
	}
	return w, nil
}

// Cache preserves the returned physical witness and its original funding operation.
type Cache struct {
	Witness         erofs.ImageCacheWitness `json:"witness"`
	SourceOperation string                  `json:"source_operation"`
}

type CacheKey struct {
	Builder string
	DiffID  string
}

// VerifyFiles binds the immutable catalog manifest to the sealed on-disk image.
func VerifyFiles(manifest erofs.ImageManifest, directory string) error {
	var disk erofs.ImageManifest
	if err := fsutil.ReadJSON(filepath.Join(directory, "image.json"), &disk); err != nil {
		return err
	}
	if !reflect.DeepEqual(disk, manifest) {
		return fmt.Errorf("image file manifest differs from frozen catalog")
	}
	return manifest.Verify(directory, manifest.Digest)
}

// countCacheHostCharge reports whether the live cache row still carries exactly
// its landed physical bytes. Import progress and cleanup use it as the proof of
// independent cache responsibility.
func countCacheHostCharge(ctx context.Context, db store.DBTX, key CacheKey, bytes int64) (int64, error) {
	return dbgen.New(db).CountCacheHostCharge(ctx, dbgen.CountCacheHostChargeParams{
		Builder:   key.Builder,
		DiffID:    key.DiffID,
		HostBytes: bytes,
	})
}
