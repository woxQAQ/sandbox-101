package oci

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/internal/store"
)

// RequireEROFS verifies mkfs.erofs, fsck.erofs, and dump.erofs are available,
// skipping unless SANDBOX_REQUIRE_EROFS_TESTS=1 forces a failure.
func RequireEROFS(t *testing.T) {
	t.Helper()
	fail := func(err error) {
		t.Helper()
		if os.Getenv("SANDBOX_REQUIRE_EROFS_TESTS") == "1" {
			t.Fatal(err)
		}
		t.Skipf("actual EROFS tool test unavailable: %v", err)
	}
	if _, err := erofs.ImageTools(context.Background()); err != nil {
		fail(err)
	}
	if _, err := exec.LookPath("dump.erofs"); err != nil {
		fail(err)
	}
	if err := erofs.RunImageTool(context.Background(), t.TempDir(), "mkfs.erofs", "--version"); err != nil {
		fail(err)
	}
}

// RequireMergedOCI verifies umoci and namespace root are available in addition
// to EROFS tooling.
func RequireMergedOCI(t *testing.T) {
	t.Helper()
	RequireEROFS(t)
	tools, err := erofs.ImageTools(context.Background())
	if err == nil {
		_, err = erofs.MergedOCITools(context.Background(), tools)
	}
	if err == nil {
		err = erofs.RunImageTool(context.Background(), t.TempDir(), "umoci", "--version")
	}
	if err == nil && os.Geteuid() != 0 {
		err = os.ErrPermission
	}
	if err != nil {
		if os.Getenv("SANDBOX_REQUIRE_EROFS_TESTS") == "1" {
			t.Fatal(err)
		}
		t.Skipf("actual OCI compatibility tool/namespace test unavailable: %v", err)
	}
}

// Extract unpacks a materialized EROFS image manifest via fsck.erofs into a
// temporary directory and returns the extracted root tree path.
func Extract(t *testing.T, stateDir string, m erofs.ImageManifest) string {
	t.Helper()
	dir := filepath.Join(stateDir, "images", m.Digest[7:])
	bindings, err := m.ReadOnlyBindings(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	args := []string{
		"--extract=" + filepath.Join(out, "tree"),
		"--xattrs",
		"--no-preserve-owner",
		"--preserve-perms",
	}
	for i, b := range bindings {
		if i != 0 {
			args = append(args, "--device="+b.HostPath)
		}
	}
	args = append(args, bindings[0].HostPath)
	if err = erofs.RunImageTool(context.Background(), out, "fsck.erofs", args...); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(out, "tree")
}

// SeedManifest inserts or updates a ready image manifest row directly in db.
func SeedManifest(ctx context.Context, db store.TransactionalDB, manifest erofs.ImageManifest) error {
	return store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
INSERT INTO images(digest, layout, state, manifest, work_dir, host_bytes, created_at)
VALUES(?, ?, 'ready', ?, '', 0, ?)
ON CONFLICT(digest) DO UPDATE SET
  layout=excluded.layout,
  state='ready',
  manifest=excluded.manifest,
  work_dir='',
  host_bytes=excluded.host_bytes
`, manifest.Digest, manifest.Layout, store.MarshalDoc(manifest), time.Now().UTC().Format(time.RFC3339Nano))
		if err != nil {
			return err
		}
		rows, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if rows != 1 {
			return fmt.Errorf("seed image manifest %s: expected 1 affected row, got %d", manifest.Digest, rows)
		}
		return nil
	})
}

// SeedReadyImage writes sealed placeholder kernel/initramfs/root.erofs files
// under stateDir/images/<digest> and records the ready manifest in db.
func SeedReadyImage(t *testing.T, db store.TransactionalDB, stateDir, digest string) erofs.ImageManifest {
	t.Helper()
	manifest := erofs.ImageManifest{
		Format:       1,
		Layout:       "merged-erofs-v1",
		Digest:       digest,
		Architecture: runtime.GOARCH,
		Files:        map[string]string{},
	}
	imageDir := filepath.Join(stateDir, "images", strings.TrimPrefix(digest, "sha256:"))
	if err := os.MkdirAll(imageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"kernel", "initramfs", "root.erofs"} {
		path := filepath.Join(imageDir, name)
		if err := os.WriteFile(path, []byte("test-"+name), 0o444); err != nil {
			t.Fatal(err)
		}
		sum, err := fsutil.DigestFile(path)
		if err != nil {
			t.Fatal(err)
		}
		manifest.Files[name] = sum
	}
	if err := fsutil.WriteJSON(filepath.Join(imageDir, "image.json"), manifest); err != nil {
		t.Fatal(err)
	}
	if err := SeedManifest(context.Background(), db, manifest); err != nil {
		t.Fatal(err)
	}
	return manifest
}
