package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsutil"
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
			return sealDir(p)
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("nonregular artifact %s", p)
		}
		return sealRegularFile(p)
	})
}

func sealDir(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	return errors.Join(unix.Fchmod(fd, 0o700), unix.Close(fd))
}

func sealRegularFile(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return errors.Join(err, unix.Close(fd))
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return errors.Join(fmt.Errorf("nonregular artifact %s", path), unix.Close(fd))
	}
	if os.Geteuid() == 0 {
		if err := unix.Fchown(fd, 0, 0); err != nil {
			return errors.Join(err, unix.Close(fd))
		}
	}
	return errors.Join(unix.Fchmod(fd, 0o444), unix.Close(fd))
}

// HashTree hashes all regular files under root except manifest.json using
// standard full-file SHA-256 ("sha256:<hex>").
func HashTree(root string) (map[string]string, error) {
	return hashTree(root, fsutil.DigestFile)
}

// HashSnapshotTree hashes all regular files under a snapshot root except
// manifest.json using canonical sparse-aware SHA-256 ("sparse-sha256-v1:<hex>").
func HashSnapshotTree(root string) (map[string]string, error) {
	return hashTree(root, fsutil.DigestFileSparseV1)
}

func hashTree(root string, digestFn func(string) (string, error)) (map[string]string, error) {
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
		h, err := digestFn(p)
		if err == nil {
			m[rel] = h
		}
		return err
	})
	return m, err
}

// VerifyFiles checks that every relative regular file under root matches its
// expected self-describing digest ("sha256:" or "sparse-sha256-v1:").
func VerifyFiles(root string, files map[string]string) error {
	for rel, want := range files {
		if filepath.IsAbs(rel) || rel == "." || rel == ".." || strings.Contains(rel, "\\") || filepath.Clean(rel) != rel ||
			strings.HasPrefix(rel, "../") {
			return fmt.Errorf("invalid artifact path")
		}
		path := filepath.Join(root, rel)
		if err := fsutil.VerifyFileDigest(path, want); err != nil {
			return fmt.Errorf("%s: %w", rel, err)
		}
	}
	return nil
}
