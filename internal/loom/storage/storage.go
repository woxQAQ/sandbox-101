package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/woxQAQ/haven/internal/fsutil"
)

// SyncTree fsyncs every regular file and directory below root bottom-up.
func SyncTree(root string) error {
	var dirs []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, p)
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("nonregular artifact %s", p)
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		err = f.Sync()
		return errors.Join(err, f.Close())
	})
	if err != nil {
		return err
	}
	for _, dir := range slices.Backward(dirs) {
		if err = fsutil.SyncDir(dir); err != nil {
			return err
		}
	}
	return nil
}

// SealTree locks directory modes to 0700 and regular files to 0444 (root-owned when euid==0).
func SealTree(root string) error {
	return filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.Chmod(p, 0o700)
		}
		if err = os.Chown(p, 0, 0); err != nil && os.Geteuid() == 0 {
			return err
		}
		return os.Chmod(p, 0o444)
	})
}

// HashTree hashes all regular files under root except manifest.json.
func HashTree(root string) (map[string]string, error) {
	m := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("nonregular snapshot artifact")
		}
		rel, _ := filepath.Rel(root, p)
		if rel == "manifest.json" {
			return nil
		}
		h, err := fsutil.DigestFile(p)
		if err == nil {
			m[rel] = h
		}
		return err
	})
	return m, err
}

// VerifyFiles checks that every relative regular file under root matches its expected sha256 digest.
func VerifyFiles(root string, files map[string]string) error {
	for rel, want := range files {
		if filepath.IsAbs(rel) || rel == "." || strings.Contains(rel, "\\") || filepath.Clean(rel) != rel ||
			strings.HasPrefix(rel, "../") {
			return fmt.Errorf("invalid artifact path")
		}
		path := filepath.Join(root, rel)
		if err := fsutil.Regular(path); err != nil {
			return err
		}
		got, err := fsutil.DigestFile(path)
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("checksum mismatch: %s", rel)
		}
	}
	return nil
}
