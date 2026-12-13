package snapshot

import (
	"bytes"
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

// Store manages immutable on-disk snapshots, manifest integrity and reader pins.
type Store struct {
	root   string
	vmRoot string

	pinMu  sync.Mutex
	counts map[string]int
}

// New creates a snapshot Store rooted at dataDir.
func New(dataDir string) *Store {
	return &Store{
		root:   filepath.Join(dataDir, "snapshots"),
		vmRoot: filepath.Join(dataDir, "vms"),
		counts: make(map[string]int),
	}
}

// Dir returns the canonical on-disk directory for snapshot id.
func (s *Store) Dir(id string) string {
	return filepath.Join(s.root, id)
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

// SealAndCommit seals a capture and atomically installs it in snapshots/.
// It returns the manifest SHA-256 and actual bytes on disk.
func (s *Store) SealAndCommit(
	boundary *storage.CaptureBoundary,
	pubDir string,
	manifest Manifest,
) (string, int64, error) {
	if !storage.ValidResourceID(manifest.ID, "snap-") {
		return "", 0, fmt.Errorf("invalid snapshot id %q", manifest.ID)
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return "", 0, fmt.Errorf("marshal snapshot manifest %s: %w", manifest.ID, err)
	}
	if err := boundary.SealPublication(pubDir, manifestBytes); err != nil {
		return "", 0, fmt.Errorf("seal snapshot %s: %w", manifest.ID, err)
	}
	if err := os.MkdirAll(s.root, 0o700); err != nil {
		return "", 0, fmt.Errorf("ensure snapshot parent dir: %w", err)
	}
	finalDir := s.Dir(manifest.ID)
	if err := boundary.Publish(finalDir); err != nil {
		return "", 0, fmt.Errorf("publish snapshot %s: %w", manifest.ID, err)
	}
	actualBytes := fsutil.DirRegularBytes(finalDir)
	return HashManifest(manifestBytes), actualBytes, nil
}

// ReadManifestFromDisk verifies the current on-disk identity and digest on every read.
func (s *Store) ReadManifestFromDisk(id, expectedSHA256 string) (Manifest, error) {
	if !storage.ValidResourceID(id, "snap-") {
		return Manifest{}, fmt.Errorf("invalid snapshot id %q", id)
	}
	if expectedSHA256 == "" {
		return Manifest{}, fmt.Errorf("snapshot %s manifest digest absent", id)
	}
	path := filepath.Join(s.Dir(id), "manifest.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, fmt.Errorf("read snapshot manifest %s: %w", id, err)
	}
	if actual := HashManifest(data); actual != expectedSHA256 {
		return Manifest{}, fmt.Errorf("snapshot %s manifest digest mismatch: got %s want %s", id, actual, expectedSHA256)
	}
	// Distinguish an explicit system tenant ("") from missing or null ownership.
	var wire struct {
		Manifest

		TenantID *string `json:"tenant_id"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return Manifest{}, fmt.Errorf("decode snapshot manifest %s: %w", id, err)
	}
	m := wire.Manifest
	if m.ID != id {
		return Manifest{}, fmt.Errorf("snapshot manifest id mismatch: got %q want %q", m.ID, id)
	}
	if len(bytes.TrimSpace(data[decoder.InputOffset():])) != 0 {
		return Manifest{}, fmt.Errorf("snapshot %s manifest has trailing data", id)
	}
	if wire.TenantID == nil {
		return Manifest{}, fmt.Errorf("snapshot %s manifest tenant_id absent", id)
	}
	m.TenantID = *wire.TenantID
	return m, nil
}

// Remove deletes both any leftover raw capture directory (under <dataDir>/vms)
// and the committed snapshot directory (under <dataDir>/snapshots).
func (s *Store) Remove(ctx context.Context, id, rawDir string) error {
	if id != "" && !storage.ValidResourceID(id, "snap-") {
		return fmt.Errorf("invalid snapshot id %q", id)
	}
	var errRaw, errFinal error
	if rawDir != "" {
		errRaw = storage.SafeRemoveTree(ctx, s.vmRoot, rawDir)
	}
	if id != "" {
		errFinal = storage.SafeRemoveTree(ctx, s.root, s.Dir(id))
	}
	return errors.Join(errRaw, errFinal)
}
