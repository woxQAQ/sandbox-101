package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/fsutil"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

func TestPrepareCloneUsesInodeIdentityWithoutHashing(t *testing.T) {
	t.Parallel()
	snapDir, dirID, digests, stats, memBytes := createSealedSnapshotFixture(t)

	// Hot-path verification + PrepareClone/CopyFile/PublishFile/SyncMaterials
	// must verify (dev, ino, mode, size, mtime) without reading content for SHA-256.
	placeholderDigests := map[string]string{
		"disk.raw":         "sha256:placeholder",
		"ch/config.json":   "sha256:placeholder",
		"ch/state.json":    "sha256:placeholder",
		"ch/memory-ranges": "sha256:placeholder",
	}
	if err := VerifyRestoreSourceIdentity(SnapshotSource{
		Path:        snapDir,
		Directory:   dirID,
		Files:       placeholderDigests,
		FileStats:   stats,
		MemoryBytes: memBytes,
	}); err != nil {
		t.Fatalf("VerifyRestoreSourceIdentity failed: %v", err)
	}
	// Ephemeral fork snapshots skip content hashing (Files=nil) while keeping sealed FileStats.
	if err := VerifyRestoreSourceIdentity(SnapshotSource{
		Path:        snapDir,
		Directory:   dirID,
		Files:       nil,
		FileStats:   stats,
		MemoryBytes: memBytes,
	}); err != nil {
		t.Fatalf("VerifyRestoreSourceIdentity with nil Files failed: %v", err)
	}
	// Offline full SHA-256 verification must still reject the placeholder digests.
	if err := VerifyRestoreSourceFiles(snapDir, dirID, placeholderDigests, memBytes); err == nil {
		t.Fatal("VerifyRestoreSourceFiles accepted placeholder digests")
	}
	if err := VerifyRestoreSourceFiles(snapDir, dirID, digests, memBytes); err != nil {
		t.Fatalf("VerifyRestoreSourceFiles failed on real digests: %v", err)
	}

	vmDir := filepath.Join(t.TempDir(), "vm-1")
	opID := "op-0123456789abcdef0123456789abcdef"
	versionDir := filepath.Join(vmDir, "versions", opID)
	resource := hosttypes.Resource{
		Dir:        vmDir,
		Disk:       filepath.Join(versionDir, "disk.raw"),
		RestoreDir: filepath.Join(versionDir, "restore"),
	}
	boundary, err := PrepareClone(RestorePreparation{
		Resource:    resource,
		OperationID: opID,
		Source:      snapDir,
		Digests:     placeholderDigests,
		FileStats:   stats,
	})
	if err != nil {
		t.Fatalf("PrepareClone failed: %v", err)
	}
	defer func() {
		_ = boundary.Close()
	}()
	for _, name := range RestoreFileNames() {
		if _, err := boundary.CopyFileReflink(name); err != nil {
			t.Fatalf("CopyFileReflink(%s): %v", name, err)
		}
		if name != "memory-ranges" {
			if err := boundary.PublishFile(name); err != nil {
				t.Fatalf("PublishFile(%s): %v", name, err)
			}
		}
	}
	if err := boundary.SyncMaterials(); err != nil {
		t.Fatalf("SyncMaterials failed: %v", err)
	}

	srcMem, err := os.Stat(filepath.Join(snapDir, "ch", "memory-ranges"))
	if err != nil {
		t.Fatal(err)
	}
	dstMem, err := os.Stat(filepath.Join(resource.RestoreDir, "memory-ranges"))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(srcMem, dstMem) {
		t.Fatal("memory-ranges was not hard-linked to sealed source inode")
	}
	srcDisk, err := os.Stat(filepath.Join(snapDir, "disk.raw"))
	if err != nil {
		t.Fatal(err)
	}
	dstDisk, err := os.Stat(resource.Disk)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(srcDisk, dstDisk) {
		t.Fatal("disk.raw must be an independent copy, not a hardlink")
	}
}

func TestVerifyRestoreSourceIdentityRejectsTamperedStatsAndInodes(t *testing.T) {
	t.Parallel()

	t.Run("missing-stats", func(t *testing.T) {
		t.Parallel()
		snapDir, dirID, digests, _, memBytes := createSealedSnapshotFixture(t)
		if err := VerifyRestoreSourceIdentity(SnapshotSource{
			Path:        snapDir,
			Directory:   dirID,
			Files:       digests,
			FileStats:   nil,
			MemoryBytes: memBytes,
		}); err == nil {
			t.Fatal("accepted missing FileStats")
		}
	})

	t.Run("mtime-changed", func(t *testing.T) {
		t.Parallel()
		snapDir, dirID, digests, stats, memBytes := createSealedSnapshotFixture(t)
		target := filepath.Join(snapDir, "disk.raw")
		shifted := time.Unix(0, stats["disk.raw"].ModTimeUnixNano).Add(2 * time.Second)
		if err := os.Chtimes(target, shifted, shifted); err != nil {
			t.Fatal(err)
		}
		if err := VerifyRestoreSourceIdentity(SnapshotSource{
			Path:        snapDir,
			Directory:   dirID,
			Files:       digests,
			FileStats:   stats,
			MemoryBytes: memBytes,
		}); err == nil {
			t.Fatal("accepted file with changed mtime")
		}
	})

	t.Run("mode-changed", func(t *testing.T) {
		t.Parallel()
		snapDir, dirID, digests, stats, memBytes := createSealedSnapshotFixture(t)
		target := filepath.Join(snapDir, "ch", "memory-ranges")
		if err := os.Chmod(target, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := VerifyRestoreSourceIdentity(SnapshotSource{
			Path:        snapDir,
			Directory:   dirID,
			Files:       digests,
			FileStats:   stats,
			MemoryBytes: memBytes,
		}); err == nil {
			t.Fatal("accepted file with changed mode")
		}
	})

	t.Run("replaced-inode-same-content", func(t *testing.T) {
		t.Parallel()
		snapDir, dirID, digests, stats, memBytes := createSealedSnapshotFixture(t)
		target := filepath.Join(snapDir, "disk.raw")
		origBytes, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		// Write the replacement before replacing target so the original inode stays
		// allocated and cannot be immediately reused by filesystems such as ext4.
		replacement := filepath.Join(snapDir, "disk.raw.replacement")
		if err := os.WriteFile(replacement, origBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(replacement, 0o444); err != nil {
			t.Fatal(err)
		}
		ts := time.Unix(0, stats["disk.raw"].ModTimeUnixNano)
		if err := os.Chtimes(replacement, ts, ts); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, target); err != nil {
			t.Fatal(err)
		}
		info, err := os.Lstat(target)
		if err != nil {
			t.Fatal(err)
		}
		got := fsutil.StatOf(info)
		want := stats["disk.raw"]
		if got.Inode == want.Inode {
			t.Fatalf("expected replaced file to have a different inode, still %d", got.Inode)
		}
		if got.Mode != want.Mode || got.Size != want.Size || got.ModTimeUnixNano != want.ModTimeUnixNano {
			t.Fatalf("expected only inode to differ: got=%+v want=%+v", got, want)
		}
		if err := VerifyRestoreSourceIdentity(SnapshotSource{
			Path:        snapDir,
			Directory:   dirID,
			Files:       digests,
			FileStats:   stats,
			MemoryBytes: memBytes,
		}); err == nil {
			t.Fatal("accepted replaced inode with identical content and mtime")
		}
	})

	t.Run("symlink-replacement", func(t *testing.T) {
		t.Parallel()
		snapDir, dirID, digests, stats, memBytes := createSealedSnapshotFixture(t)
		target := filepath.Join(snapDir, "disk.raw")
		moved := filepath.Join(t.TempDir(), "moved-disk.raw")
		if err := os.Rename(target, moved); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(moved, target); err != nil {
			t.Fatal(err)
		}
		if err := VerifyRestoreSourceIdentity(SnapshotSource{
			Path:        snapDir,
			Directory:   dirID,
			Files:       digests,
			FileStats:   stats,
			MemoryBytes: memBytes,
		}); err == nil {
			t.Fatal("accepted symlink replacement")
		}
	})

	t.Run("memory-bytes-mismatch", func(t *testing.T) {
		t.Parallel()
		snapDir, dirID, digests, stats, memBytes := createSealedSnapshotFixture(t)
		if err := VerifyRestoreSourceIdentity(SnapshotSource{
			Path:        snapDir,
			Directory:   dirID,
			Files:       digests,
			FileStats:   stats,
			MemoryBytes: memBytes * 2,
		}); err == nil {
			t.Fatal("accepted mismatched memoryBytes")
		}
	})
}

func createSealedSnapshotFixture(t *testing.T) (string, fsutil.FileIdentity, map[string]string, map[string]fsutil.FileStat, uint64) {
	t.Helper()
	page := uint64(os.Getpagesize())
	snapDir := filepath.Join(t.TempDir(), "snap-0123456789abcdef0123456789abcdef")
	chDir := filepath.Join(snapDir, "ch")
	if err := os.MkdirAll(chDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stateJSON := `{"snapshots":{"memory-manager":{"snapshot_data":{"state":"{\"memory_ranges\":{\"data\":[{\"gpa\":0,\"length\":` +
		itoaUint64(page) + `}]},\"guest_ram_mappings\":[{\"gpa\":0,\"size\":` +
		itoaUint64(page) + `,\"zone_id\":\"mem0\",\"virtio_mem\":false,\"file_offset\":0}],\"boot_ram\":` +
		itoaUint64(page) + `,\"current_ram\":` + itoaUint64(page) + `}"}}}}`
	files := map[string][]byte{
		"disk.raw":         make([]byte, page),
		"ch/config.json":   []byte(`{"cpus":{"boot_vcpus":1}}`),
		"ch/state.json":    []byte(stateJSON),
		"ch/memory-ranges": make([]byte, page),
	}
	for rel, body := range files {
		if err := os.WriteFile(filepath.Join(snapDir, rel), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	digests, err := HashTree(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := SealTree(snapDir); err != nil {
		t.Fatal(err)
	}
	stats, err := StatCaptureFiles(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	return snapDir, fsutil.IdentityOf(info), digests, stats, page
}

func itoaUint64(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
