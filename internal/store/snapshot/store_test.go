package snapshot

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func TestStoreManifestIntegrityAndPins(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	st := New(dataDir)

	id := NewID(KindGolden)
	dir := st.Dir(id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	want := Manifest{
		Format: 1,
		ID:     id,
		Kind:   KindNameGolden,
		Image:  "sha256:deadbeef",
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 128,
			DiskMiB:   64,
		},
	}
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o400); err != nil {
		t.Fatal(err)
	}
	digest := HashManifest(raw)

	got, err := st.LoadManifest(id, digest)
	if err != nil {
		t.Fatalf("LoadManifest failed: %v", err)
	}
	if got.ID != want.ID || got.Image != want.Image || got.Shape != want.Shape {
		t.Fatalf("LoadManifest = %+v, want %+v", got, want)
	}

	// Verify tampered digest fails on a fresh uncached store.
	if _, err := New(dataDir).LoadManifest(id, "0000"); err == nil {
		t.Fatal("expected digest mismatch error")
	}

	// Pinning tracks concurrent readers idempotently.
	if st.Pinned(id) {
		t.Fatal("expected unpinned initially")
	}
	r1 := st.Pin(id)
	r2 := st.Pin(id)
	if !st.Pinned(id) {
		t.Fatal("expected pinned")
	}
	r1()
	r1() // idempotent
	if !st.Pinned(id) {
		t.Fatal("expected still pinned while r2 active")
	}
	r2()
	if st.Pinned(id) {
		t.Fatal("expected unpinned after all releases")
	}

	if err := st.Remove(context.Background(), id, ""); err != nil {
		t.Fatalf("Remove failed: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("expected snapshot dir removed, stat err = %v", err)
	}
}
