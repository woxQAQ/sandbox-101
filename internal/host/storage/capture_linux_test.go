package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/fsutil"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

func TestMaterializeWithReportAndSealPublicationDropCache(t *testing.T) {
	root := t.TempDir()
	vmDir := filepath.Join(root, "vms", "vm-1")
	if err := os.MkdirAll(filepath.Join(vmDir, "capture"), 0o711); err != nil {
		t.Fatal(err)
	}
	res := hosttypes.Resource{
		Dir: vmDir,
	}
	boundary, err := PrepareCapture(res, "op-0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatalf("PrepareCapture: %v", err)
	}
	chDir := filepath.Join(boundary.Path, "ch")
	memSize := 64 << 10
	for name, content := range map[string][]byte{
		"config.json":   []byte(`{"memory":{"size":65536}}`),
		"state.json":    []byte(`{"snapshots":{}}`),
		"memory-ranges": bytes.Repeat([]byte{0x42}, memSize),
	} {
		if err := os.WriteFile(filepath.Join(chDir, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pubDir := filepath.Join(boundary.Path, "publication")
	if err := os.WriteFile(filepath.Join(pubDir, "disk.raw"), bytes.Repeat([]byte{0x11}, 64<<10), 0o600); err != nil {
		t.Fatal(err)
	}

	probe, err := fsutil.ProbeReflink(chDir, pubDir)
	if err != nil {
		t.Fatalf("ProbeReflink: %v", err)
	}
	report, err := boundary.MaterializeWithReport(1)
	if err != nil {
		t.Fatalf("MaterializeWithReport: %v", err)
	}
	if len(report.Reflinked) != 3 {
		t.Fatalf("expected 3 materialized entries, got %+v", report.Reflinked)
	}
	if want := probe == fsutil.ReflinkSupported; report.MemoryReflinked() != want {
		t.Fatalf("MemoryReflinked=%v, ProbeReflink=%q", report.MemoryReflinked(), probe)
	}
	if err := boundary.SealPublication(pubDir, []byte(`{"id":"snap-test"}`)); err != nil {
		t.Fatalf("SealPublication: %v", err)
	}
}

func TestHashSnapshotTreeAndDualPrefixVerification(t *testing.T) {
	dir := t.TempDir()
	chDir := filepath.Join(dir, "ch")
	if err := os.MkdirAll(chDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chDir, "config.json"), []byte(`{"v":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chDir, "state.json"), []byte(`{"s":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// Sparse disk.raw and memory-ranges.
	for _, rel := range []string{"disk.raw", filepath.Join("ch", "memory-ranges")} {
		f, err := os.OpenFile(filepath.Join(dir, rel), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(4 << 20); err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt([]byte("non-zero-data"), 2<<20); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}

	legacy, err := HashTree(dir)
	if err != nil {
		t.Fatalf("HashTree: %v", err)
	}
	sparse, err := HashSnapshotTree(dir)
	if err != nil {
		t.Fatalf("HashSnapshotTree: %v", err)
	}
	for rel, digest := range sparse {
		if !strings.HasPrefix(digest, fsutil.DigestPrefixSparseV1) {
			t.Fatalf("expected sparse-sha256-v1 prefix for %s, got %q", rel, digest)
		}
	}
	if err := VerifyFiles(dir, legacy); err != nil {
		t.Fatalf("VerifyFiles(legacy sha256): %v", err)
	}
	if err := VerifyFiles(dir, sparse); err != nil {
		t.Fatalf("VerifyFiles(sparse-sha256-v1): %v", err)
	}
	if _, err := inspectRestoreFile(filepath.Join(dir, "disk.raw"), sparse["disk.raw"], 4<<20, false); err != nil {
		t.Fatalf("inspectRestoreFile(sparse-sha256-v1): %v", err)
	}
	if _, err := inspectRestoreFile(filepath.Join(dir, "disk.raw"), legacy["disk.raw"], 4<<20, false); err != nil {
		t.Fatalf("inspectRestoreFile(legacy sha256): %v", err)
	}
	if err := VerifyFiles(dir, map[string]string{
		"disk.raw": "unknown:deadbeef",
	}); err == nil {
		t.Fatal("expected unknown digest prefix to fail closed")
	}
}
