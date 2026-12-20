package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCleanupNeverFollowsStorageLinks(t *testing.T) {
	m, err := NewHostManager(Config{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	marker := filepath.Join(outside, "writable.img")
	if err := os.WriteFile(marker, []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	instance, err := m.layout.InstanceDir("current")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, instance); err != nil {
		t.Fatal(err)
	}
	if err := m.RemoveInstanceVolume(t.Context(), "current"); err == nil {
		t.Fatal("accepted linked instance root")
	}
	if err := os.Remove(instance); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(instance, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{
		filepath.Join(instance, "writable.img"),
		filepath.Join(m.layout.StagingDir(), "unfinished"),
		filepath.Join(m.layout.ImagesDir(), ".image-partial"),
	} {
		if err := os.Symlink(outside, p); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := m.CleanStaging(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := m.RemoveInstanceVolume(t.Context(), "current"); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{m.layout.StagingDir(), m.layout.ImagesDir(), m.layout.InstancesDir()} {
		entries, err := os.ReadDir(path)
		if err != nil || len(entries) != 0 {
			t.Fatalf("cleanup residue in %s: %v %v", path, entries, err)
		}
	}
	if got, err := os.ReadFile(marker); err != nil || string(got) != "private" {
		t.Fatalf("cleanup escaped the data directory: %v", err)
	}
}
