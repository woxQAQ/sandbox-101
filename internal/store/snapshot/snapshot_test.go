package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/types"
)

func TestStoreManifestIntegrityAndPins(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	st := New(dataDir)

	id := NewID()
	dir := st.Dir(id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	want := Manifest{
		ID:            id,
		Image:         "sha256:deadbeef",
		GuestFeatures: []string{GuestFeatureWorkloadFreezer},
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

	got, err := st.ReadManifestFromDisk(id, digest)
	if err != nil {
		t.Fatalf("ReadManifestFromDisk failed: %v", err)
	}
	if got.ID != want.ID || got.Image != want.Image || got.Shape != want.Shape || !got.HasGuestFeature(GuestFeatureWorkloadFreezer) {
		t.Fatalf("ReadManifestFromDisk = %+v, want %+v", got, want)
	}

	if _, err := st.ReadManifestFromDisk(id, "0000"); err == nil {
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

func TestCommitAndUncachedVerification(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := New(root)
	vm := host.Resource{
		Dir: filepath.Join(root, "vms", "vm-1"),
	}
	if err := os.MkdirAll(filepath.Join(vm.Dir, "capture"), 0o711); err != nil {
		t.Fatal(err)
	}
	boundary, err := storage.PrepareCapture(vm, "op-0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(boundary.Path, "publication")
	id := NewID()
	invalid := Manifest{
		ID: "tpl-0123456789abcdef0123456789abcdef",
	}
	if _, _, err := st.SealAndCommit(boundary, stage, invalid); err == nil {
		t.Fatal("accepted a template ID as a snapshot ID")
	}
	m := Manifest{
		ID:        id,
		Directory: boundary.SnapshotDirIdentity,
	}
	digest, _, err := st.SealAndCommit(boundary, stage, m)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "snapshots", id, "manifest.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if fields["kind"] != nil || string(fields["tenant_id"]) != `""` {
		t.Fatalf("unexpected manifest fields: %s", raw)
	}
	if _, err := st.ReadManifestFromDisk(id, digest); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReadManifestFromDisk(id, digest); err == nil {
		t.Fatal("disk verification used a cached manifest after deletion")
	}
}

func TestManifestDiskValidation(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := New(root)
	const suffix = "0123456789abcdef0123456789abcdef"
	for _, tc := range []struct {
		name   string
		prefix string
		fields string
		valid  bool
	}{
		{"system", "snap-", `"tenant_id":""`, true},
		{"tenant", "snap-", `"tenant_id":"t"`, true},
		{"template id", "tpl-", `"tenant_id":"t"`, false},
		{"checkpoint id", "ckpt-", `"tenant_id":"t"`, false},
		{"missing owner", "snap-", `"image":"guest"`, false},
		{"null owner", "snap-", `"tenant_id":null`, false},
		{"unexpected kind", "snap-", `"tenant_id":"","kind":""`, false},
		{"trailing object", "snap-", `"tenant_id":""},{`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := tc.prefix + suffix
			dir := filepath.Join(root, "snapshots", id)
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			raw := fmt.Appendf(nil, `{"id":%q,%s}`, id, tc.fields)
			if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := st.ReadManifestFromDisk(id, HashManifest(raw)); (err == nil) != tc.valid {
				t.Fatalf("manifest %s, valid=%t, err=%v", raw, tc.valid, err)
			}
		})
	}
	var pathErr *os.PathError
	if _, err := st.ReadManifestFromDisk(NewID(), "missing"); !errors.As(err, &pathErr) || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missing manifest path error, got %v", err)
	}
}
