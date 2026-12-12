package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/storage"
)

// Store manages immutable on-disk snapshot/golden directories under dataDir,
// manifest.json integrity verification and caching, and in-process reader pins.
type Store struct {
	dataDir string

	cacheMu sync.RWMutex
	cache   map[string]Manifest

	pinMu  sync.Mutex
	counts map[string]int
}

// New creates a snapshot Store rooted at dataDir (<dataDir>/snapshots and <dataDir>/goldens).
func New(dataDir string) *Store {
	return &Store{
		dataDir: dataDir,
		cache:   make(map[string]Manifest),
		counts:  make(map[string]int),
	}
}

// ParentDir returns <dataDir>/goldens for gold-* IDs and <dataDir>/snapshots otherwise.
func (s *Store) ParentDir(id string) string {
	return ParentDir(s.dataDir, id)
}

// Dir returns the canonical on-disk directory for snapshot id.
func (s *Store) Dir(id string) string {
	return Dir(s.dataDir, id)
}

// Pin increments the in-memory reader pin count for id and returns an idempotent
// release function. Pinned snapshots cannot be deleted from disk.
func (s *Store) Pin(id string) func() {
	s.pinMu.Lock()
	s.counts[id]++
	s.pinMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.pinMu.Lock()
			s.counts[id]--
			if s.counts[id] <= 0 {
				delete(s.counts, id)
			}
			s.pinMu.Unlock()
		})
	}
}

// Pinned reports whether id currently has any active in-process readers.
func (s *Store) Pinned(id string) bool {
	s.pinMu.Lock()
	defer s.pinMu.Unlock()
	return s.counts[id] > 0
}

// SealAndPublish writes manifest.json into pubDir, seals and fsyncs the directory,
// atomically publishes it to <dataDir>/{snapshots,goldens}/<id>, caches the
// immutable manifest, and returns (manifestSHA256, actualBytes, error).
func (s *Store) SealAndPublish(
	boundary *storage.CaptureBoundary,
	pubDir string,
	manifest Manifest,
) (string, int64, error) {
	if err := verifyManifestKind(manifest.ID, manifest.Kind); err != nil {
		return "", 0, err
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return "", 0, fmt.Errorf("marshal snapshot manifest %s: %w", manifest.ID, err)
	}
	if err := boundary.SealPublication(pubDir, manifestBytes); err != nil {
		return "", 0, fmt.Errorf("seal snapshot %s: %w", manifest.ID, err)
	}
	parentDir := s.ParentDir(manifest.ID)
	if err := os.MkdirAll(parentDir, 0o700); err != nil {
		return "", 0, fmt.Errorf("ensure snapshot parent dir: %w", err)
	}
	finalDir := s.Dir(manifest.ID)
	if err := boundary.Publish(finalDir); err != nil {
		return "", 0, fmt.Errorf("publish snapshot %s: %w", manifest.ID, err)
	}
	actualBytes := fsutil.DirRegularBytes(finalDir)
	digest := HashManifest(manifestBytes)

	s.cacheMu.Lock()
	s.cache[manifest.ID] = manifest
	s.cacheMu.Unlock()
	return digest, actualBytes, nil
}

// LoadManifest reads and verifies <dir>/manifest.json against expectedSHA256.
// Immutable verified manifests are cached in memory for hot-path reuse.
func (s *Store) LoadManifest(id, expectedSHA256 string) (Manifest, error) {
	if expectedSHA256 == "" {
		return Manifest{}, fmt.Errorf("snapshot %s manifest digest absent", id)
	}
	s.cacheMu.RLock()
	cached, ok := s.cache[id]
	s.cacheMu.RUnlock()
	if ok {
		return cached, nil
	}

	manifest, err := s.readManifestFromDisk(id, expectedSHA256)
	if err != nil {
		return Manifest{}, err
	}
	s.cacheMu.Lock()
	s.cache[id] = manifest
	s.cacheMu.Unlock()
	return manifest, nil
}

func (s *Store) readManifestFromDisk(id, expectedSHA256 string) (Manifest, error) {
	path := filepath.Join(s.Dir(id), "manifest.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, fmt.Errorf("read snapshot manifest %s: %w", id, err)
	}
	if actual := HashManifest(data); actual != expectedSHA256 {
		return Manifest{}, fmt.Errorf("snapshot %s manifest digest mismatch: got %s want %s", id, actual, expectedSHA256)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("decode snapshot manifest %s: %w", id, err)
	}
	if m.ID != "" && m.ID != id {
		return Manifest{}, fmt.Errorf("snapshot manifest id mismatch: got %q want %q", m.ID, id)
	}
	if err := verifyManifestKind(id, m.Kind); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// verifyManifestKind rejects manifests whose recorded kind disagrees with the
// immutable ID prefix convention of the published directory.
func verifyManifestKind(id, manifestKind string) error {
	prefixKind, ok := KindOf(id)
	if !ok {
		return fmt.Errorf("snapshot %s has no recognized kind prefix", id)
	}
	want := KindName(prefixKind)
	if manifestKind == "" {
		return fmt.Errorf("snapshot %s manifest kind absent", id)
	}
	if manifestKind != want {
		return fmt.Errorf("snapshot %s manifest kind mismatch: got %q want %q", id, manifestKind, want)
	}
	return nil
}

// Remove deletes both any leftover raw capture directory (under <dataDir>/vms)
// and the published snapshot directory (under <dataDir>/{snapshots,goldens}),
// and evicts id from the in-memory manifest cache.
func (s *Store) Remove(ctx context.Context, id, rawDir string) error {
	s.cacheMu.Lock()
	delete(s.cache, id)
	s.cacheMu.Unlock()
	var errRaw, errFinal error
	if rawDir != "" {
		errRaw = storage.SafeRemoveTree(ctx, filepath.Join(s.dataDir, "vms"), rawDir)
	}
	if id != "" {
		errFinal = storage.SafeRemoveTree(ctx, s.ParentDir(id), s.Dir(id))
	}
	return errors.Join(errRaw, errFinal)
}
