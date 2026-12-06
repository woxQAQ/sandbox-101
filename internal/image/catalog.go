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

// LoadVerifiedManifest reads the published manifest for digest and verifies its
// sealed on-disk files under stateDir before returning it.
func LoadVerifiedManifest(ctx context.Context, db store.DBTX, stateDir, digest string) (erofs.ImageManifest, error) {
	manifest, err := LoadManifest(ctx, db, digest)
	if err != nil {
		return erofs.ImageManifest{}, err
	}
	if err = VerifyManifestFiles(manifest, stateDir); err != nil {
		return erofs.ImageManifest{}, err
	}
	return manifest, nil
}

// LoadManifest reads the published manifest for digest. Returns sql.ErrNoRows if
// the image does not exist or is not ready.
func LoadManifest(ctx context.Context, db store.DBTX, digest string) (erofs.ImageManifest, error) {
	var manifest erofs.ImageManifest
	row, err := dbgen.New(db).GetImage(ctx, digest)
	if err != nil {
		return manifest, err
	}
	if row.State != "ready" || len(row.Manifest) == 0 {
		return manifest, sql.ErrNoRows
	}
	if err := json.Unmarshal(row.Manifest, &manifest); err != nil {
		return manifest, fmt.Errorf("decode image manifest %s: %w", digest, err)
	}
	return manifest, nil
}

// PublishedDigests enumerates all ready image digests.
func PublishedDigests(ctx context.Context, db store.DBTX) ([]string, error) {
	rows, err := dbgen.New(db).ListReadyImages(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.Digest)
	}
	return out, nil
}

// VerifyFiles binds the catalog manifest to the sealed on-disk image directory.
func VerifyFiles(manifest erofs.ImageManifest, directory string) error {
	var disk erofs.ImageManifest
	if err := fsutil.ReadJSON(filepath.Join(directory, "image.json"), &disk); err != nil {
		return err
	}
	if !reflect.DeepEqual(disk, manifest) {
		return fmt.Errorf("image file manifest differs from catalog")
	}
	return manifest.Verify(directory, manifest.Digest)
}
