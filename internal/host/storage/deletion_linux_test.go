package storage_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/host/storage"
)

func TestSafeRemoveTreeBehaviour(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	outside := t.TempDir()

	// Idempotent on missing target.
	if err := storage.SafeRemoveTree(ctx, root, filepath.Join(root, "missing")); err != nil {
		t.Fatalf("missing target failed: %v", err)
	}

	// Refuses root itself and escaped paths.
	if err := storage.SafeRemoveTree(ctx, root, root); err == nil {
		t.Fatal("removed root directory itself")
	}
	if err := storage.SafeRemoveTree(ctx, root, outside); err == nil {
		t.Fatal("removed path outside root")
	}

	// Refuses symlink escape.
	link := filepath.Join(root, "escape")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	if err := storage.SafeRemoveTree(ctx, root, link); err == nil {
		t.Fatal("followed symlink target")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside directory damaged: %v", err)
	}

	// Removes a sealed directory tree cleanly.
	sealed := filepath.Join(root, "snap-1")
	if err := os.MkdirAll(filepath.Join(sealed, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sealed, "sub", "data"), []byte("ok"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := storage.SealTree(sealed); err != nil {
		t.Fatal(err)
	}
	if err := storage.SafeRemoveTree(ctx, root, sealed); err != nil {
		t.Fatalf("failed to remove sealed tree: %v", err)
	}
	if _, err := os.Lstat(sealed); !os.IsNotExist(err) {
		t.Fatalf("sealed tree still exists: %v", err)
	}
}

func TestSealTreeRejectsSymlinkAndVerifyFilesRejectsParent(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "target.txt")
	if err := os.WriteFile(outside, []byte("keep-writable"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}

	if err := storage.SealTree(root); err == nil {
		t.Fatal("SealTree succeeded on directory containing a symlink")
	}
	info, err := os.Stat(outside)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("SealTree mutated symlink target mode: got %o, want 0644", got)
	}

	if err := storage.VerifyFiles(root, map[string]string{
		"..": "sha256:00",
	}); err == nil {
		t.Fatal("VerifyFiles accepted '..' path")
	} else if err.Error() != "invalid artifact path" {
		t.Fatalf("VerifyFiles('..') returned %q, want invalid artifact path", err.Error())
	}
}
