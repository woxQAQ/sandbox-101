package fsx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func naiveSHA256(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(data)
	return DigestPrefixSHA256 + hex.EncodeToString(sum[:])
}

func TestDigestFileMatchesFullReadAndRespectsContext(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "dense")
	payload := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	if err := os.WriteFile(p, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := DigestFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if want := naiveSHA256(t, p); got != want {
		t.Fatalf("got %s want %s", got, want)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := DigestFileContext(ctx, p); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestDigestFileSparseV1LayoutInvariance(t *testing.T) {
	dir := t.TempDir()
	const totalSize = (1 << 20) + 13 // 1 MiB + 13 bytes (non-64K-aligned)

	// Build canonical logical byte image with:
	// - leading zeros [0, 128 KiB)
	// - data at block 2 [128 KiB, 133 KiB)
	// - two fragmented extents inside the same 64 KiB block 5
	// - data crossing the block 7 -> block 8 boundary
	// - allocated zero block at block 10
	// - trailing zeros up to totalSize
	full := make([]byte, totalSize)
	copy(full[128<<10:], bytes.Repeat([]byte("alpha"), 1024))
	copy(full[(5<<16)+(4<<10):], bytes.Repeat([]byte("frag1"), 800))
	copy(full[(5<<16)+(24<<10):], bytes.Repeat([]byte("frag2"), 800))
	copy(full[(7<<16)+(60<<10):], bytes.Repeat([]byte("cross"), 2048))

	// 1. Dense file with explicit zero bytes everywhere (zero kernel holes).
	densePath := filepath.Join(dir, "dense.raw")
	if err := os.WriteFile(densePath, full, 0o600); err != nil {
		t.Fatal(err)
	}

	// 2. True sparse file via Truncate + WriteAt (kernel SEEK_HOLE regions).
	sparsePath := filepath.Join(dir, "sparse.raw")
	sf, err := os.OpenFile(sparsePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := sf.Truncate(totalSize); err != nil {
		t.Fatal(err)
	}
	for _, span := range []struct {
		off int64
		len int
	}{
		{128 << 10, 5 * 1024},
		{(5 << 16) + (4 << 10), 5 * 800},
		{(5 << 16) + (24 << 10), 5 * 800},
		{(7 << 16) + (60 << 10), 5 * 2048},
		{10 << 16, 64 << 10}, // explicitly write allocated zero block
	} {
		if _, err := sf.WriteAt(full[span.off:span.off+int64(span.len)], span.off); err != nil {
			t.Fatal(err)
		}
	}
	if err := sf.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := sf.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. Punched-hole copy of dense file (best-effort FALLOC_FL_PUNCH_HOLE).
	punchedPath := filepath.Join(dir, "punched.raw")
	if err := os.WriteFile(punchedPath, full, 0o600); err != nil {
		t.Fatal(err)
	}
	pf, err := os.OpenFile(punchedPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	_ = unix.Fallocate(int(pf.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, 0, 128<<10)
	_ = unix.Fallocate(int(pf.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, 10<<16, 64<<10)
	if err := pf.Close(); err != nil {
		t.Fatal(err)
	}

	denseDigest, err := DigestFileSparseV1(densePath)
	if err != nil {
		t.Fatalf("DigestFileSparseV1(dense): %v", err)
	}
	if !strings.HasPrefix(denseDigest, DigestPrefixSparseV1) {
		t.Fatalf("unexpected prefix: %s", denseDigest)
	}
	sparseDigest, err := DigestFileSparseV1(sparsePath)
	if err != nil {
		t.Fatalf("DigestFileSparseV1(sparse): %v", err)
	}
	punchedDigest, err := DigestFileSparseV1(punchedPath)
	if err != nil {
		t.Fatalf("DigestFileSparseV1(punched): %v", err)
	}

	// 4. Fallback scan without SEEK_DATA/SEEK_HOLE.
	f, err := os.Open(sparsePath)
	if err != nil {
		t.Fatal(err)
	}
	fallbackDigest, err := digestFileSparseV1FD(f, false)
	_ = f.Close()
	if err != nil {
		t.Fatalf("digestFileSparseV1FD(fallback): %v", err)
	}

	if sparseDigest != denseDigest {
		t.Fatalf("sparse vs dense mismatch: %s != %s", sparseDigest, denseDigest)
	}
	if punchedDigest != denseDigest {
		t.Fatalf("punched vs dense mismatch: %s != %s", punchedDigest, denseDigest)
	}
	if fallbackDigest != denseDigest {
		t.Fatalf("fallback vs dense mismatch: %s != %s", fallbackDigest, denseDigest)
	}
}

func TestDigestFileSparseV1BoundariesAndCollisions(t *testing.T) {
	dir := t.TempDir()

	makeSparse := func(name string, size, writeOff int64, payload []byte) string {
		p := filepath.Join(dir, name)
		f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(size); err != nil {
			t.Fatal(err)
		}
		if len(payload) > 0 {
			if _, err := f.WriteAt(payload, writeOff); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		return p
	}

	dEmpty, err := DigestFileSparseV1(makeSparse("empty", 0, 0, nil))
	if err != nil {
		t.Fatal(err)
	}
	dZero64K, err := DigestFileSparseV1(makeSparse("zero64k", 64<<10, 0, nil))
	if err != nil {
		t.Fatal(err)
	}
	dZero128K, err := DigestFileSparseV1(makeSparse("zero128k", 128<<10, 0, nil))
	if err != nil {
		t.Fatal(err)
	}
	if dEmpty == dZero64K || dZero64K == dZero128K || dEmpty == dZero128K {
		t.Fatalf("all-zero files of different sizes must have distinct digests: empty=%s 64k=%s 128k=%s", dEmpty, dZero64K, dZero128K)
	}

	dBlock1, err := DigestFileSparseV1(makeSparse("b1", 256<<10, 64<<10, []byte("hello")))
	if err != nil {
		t.Fatal(err)
	}
	dBlock2, err := DigestFileSparseV1(makeSparse("b2", 256<<10, 128<<10, []byte("hello")))
	if err != nil {
		t.Fatal(err)
	}
	dFlipped, err := DigestFileSparseV1(makeSparse("b1-flip", 256<<10, 64<<10, []byte("hellp")))
	if err != nil {
		t.Fatal(err)
	}
	if dBlock1 == dBlock2 {
		t.Fatalf("identical payload at different block indices collided: %s", dBlock1)
	}
	if dBlock1 == dFlipped {
		t.Fatalf("single-byte flip did not change digest: %s", dBlock1)
	}
}

func TestVerifyFileDigestDispatch(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "sample.bin")
	if err := os.WriteFile(p, []byte("verify-me"), 0o600); err != nil {
		t.Fatal(err)
	}
	sha, err := DigestFile(p)
	if err != nil {
		t.Fatal(err)
	}
	sparse, err := DigestFileSparseV1(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyFileDigest(p, sha); err != nil {
		t.Fatalf("VerifyFileDigest(sha256): %v", err)
	}
	if err := VerifyFileDigest(p, sparse); err != nil {
		t.Fatalf("VerifyFileDigest(sparse-sha256-v1): %v", err)
	}
	if err := VerifyFileDigest(p, DigestPrefixSHA256+strings.Repeat("0", 64)); err == nil {
		t.Fatal("expected sha256 mismatch to fail")
	}
	if err := VerifyFileDigest(p, DigestPrefixSparseV1+strings.Repeat("0", 64)); err == nil {
		t.Fatal("expected sparse-sha256-v1 mismatch to fail")
	}
	for _, bad := range []string{"", "md5:1234", "blake3:" + strings.Repeat("a", 64)} {
		if err := VerifyFileDigest(p, bad); err == nil {
			t.Fatalf("expected unknown digest scheme %q to fail closed", bad)
		}
	}
}

func TestDropPageCache(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "payload.bin")
	if err := os.WriteFile(p, bytes.Repeat([]byte{0xab}, 64<<10), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := DropPageCache(p); err != nil {
		t.Fatalf("DropPageCache(%s): %v", p, err)
	}
	if err := DropPageCache(dir); err == nil {
		t.Fatal("expected DropPageCache on directory to fail")
	}
	if err := DropPageCache(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected ErrNotExist, got %v", err)
	}
}

func TestInspectFileExtentsAndReflink(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.bin")
	dst := filepath.Join(dir, "dst.bin")

	const totalSize = 256 << 10
	f, err := os.OpenFile(src, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(bytes.Repeat([]byte{0x3c}, totalSize)); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	probe, err := ProbeReflink(dir, dir)
	if err != nil {
		t.Fatalf("ProbeReflink: %v", err)
	}
	if err := ProbeHardlink(dir, dir); err != nil {
		t.Fatalf("ProbeHardlink: %v", err)
	}

	srcStats, err := InspectFileExtents(src)
	if err != nil {
		t.Fatalf("InspectFileExtents(src): %v", err)
	}
	if srcStats.LogicalBytes != totalSize {
		t.Fatalf("src logical bytes = %d, want %d", srcStats.LogicalBytes, totalSize)
	}
	if srcStats.FIEMAPOK {
		if srcStats.ExclusiveBytes != totalSize || srcStats.SharedBytes != 0 {
			t.Fatalf("expected unshared src extents, got %+v", srcStats)
		}
		if srcStats.ExclusiveRatio() != 1.0 {
			t.Fatalf("expected src exclusive ratio 1.0, got %v", srcStats.ExclusiveRatio())
		}
	}

	reflinked, err := CopyFileReflink(src, dst, 0o600)
	if err != nil {
		t.Fatalf("CopyFileReflink: %v", err)
	}
	if wantReflink := probe == ReflinkSupported; reflinked != wantReflink {
		t.Fatalf("CopyFileReflink reflinked=%v, ProbeReflink=%q", reflinked, probe)
	}

	if reflinked {
		dstStats, err := InspectFileExtents(dst)
		if err != nil {
			t.Fatalf("InspectFileExtents(dst): %v", err)
		}
		if !dstStats.FIEMAPOK {
			t.Fatalf("expected FIEMAPOK on reflink-capable filesystem: %+v", dstStats)
		}
		if dstStats.SharedBytes != totalSize || dstStats.ExclusiveBytes != 0 {
			t.Fatalf("expected fully shared reflinked dst extents, got %+v", dstStats)
		}
		if dstStats.ExclusiveRatio() != 0 {
			t.Fatalf("expected 0 exclusive ratio for fresh reflink, got %v", dstStats.ExclusiveRatio())
		}

		// Overwrite 64 KiB in dst to trigger COW and verify mixed shared + exclusive reporting.
		df, err := os.OpenFile(dst, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := df.WriteAt(bytes.Repeat([]byte{0x7e}, 64<<10), 0); err != nil {
			t.Fatal(err)
		}
		if err := df.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := df.Close(); err != nil {
			t.Fatal(err)
		}
		afterCOW, err := InspectFileExtents(dst)
		if err != nil {
			t.Fatalf("InspectFileExtents(dst after COW): %v", err)
		}
		if afterCOW.SharedBytes <= 0 || afterCOW.ExclusiveBytes <= 0 {
			t.Fatalf("expected both shared and exclusive extents after partial COW write, got %+v", afterCOW)
		}
		if ratio := afterCOW.ExclusiveRatio(); ratio <= 0 || ratio >= 1 {
			t.Fatalf("expected 0 < exclusive ratio < 1, got %v (%+v)", ratio, afterCOW)
		}
	}
}

func TestDirRegularBytes(t *testing.T) {
	t.Parallel()
	if got := DirRegularBytes(filepath.Join(t.TempDir(), "missing")); got != 0 {
		t.Fatalf("DirRegularBytes(missing) = %d, want 0", got)
	}

	root := t.TempDir()
	sub := filepath.Join(root, "nested", "deep")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	f1 := filepath.Join(root, "a.bin")
	f2 := filepath.Join(sub, "b.bin")
	if err := os.WriteFile(f1, bytes.Repeat([]byte("a"), 128), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f2, bytes.Repeat([]byte("b"), 256), 0o600); err != nil {
		t.Fatal(err)
	}
	// Symlink to a large external file and broken symlink must both be ignored.
	outside := filepath.Join(t.TempDir(), "external.bin")
	if err := os.WriteFile(outside, bytes.Repeat([]byte("x"), 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link-file")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "nonexistent"), filepath.Join(sub, "link-broken")); err != nil {
		t.Fatal(err)
	}

	if got := DirRegularBytes(root); got != 128+256 {
		t.Fatalf("DirRegularBytes(root) = %d, want %d", got, 128+256)
	}
}

func TestFitsDisk(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		held   int64
		free   int64
		safety int64
		need   int64
		want   bool
	}{
		{"exact_fit", 100, 500, 150, 250, true},
		{"zero_need_exact", 350, 500, 150, 0, true},
		{"exceeds_by_one", 100, 500, 150, 251, false},
		{"held_exceeds_free", 501, 500, 0, 0, false},
		{"safety_exceeds_remaining", 400, 500, 101, 0, false},
		{"negative_need", 0, 500, 0, -1, false},
		{"negative_held_no_overflow", -1, math.MaxInt64, 0, 1, false},
		{"negative_safety_no_overflow", 0, math.MaxInt64, -1, 1, false},
		{"negative_free", 0, -10, 0, 0, false},
		{"max_int64_exact", math.MaxInt64 / 2, math.MaxInt64, 1, math.MaxInt64 - math.MaxInt64/2 - 1, true},
		{"max_int64_overflow_guard", math.MaxInt64 / 2, math.MaxInt64, 1, math.MaxInt64 - math.MaxInt64/2, false},
	}
	for _, tc := range cases {
		if got := FitsDisk(tc.held, tc.free, tc.safety, tc.need); got != tc.want {
			t.Errorf("%s: FitsDisk(%d, %d, %d, %d) = %v, want %v", tc.name, tc.held, tc.free, tc.safety, tc.need, got, tc.want)
		}
	}
}

func BenchmarkDigestFile(b *testing.B) {
	cases := []struct {
		name      string
		totalSize int64
		dataBytes int64
		segments  int
	}{
		{
			name:      "sparse_1GiB_all_hole",
			totalSize: 1 << 30,
			dataBytes: 0,
			segments:  0,
		},
		{
			name:      "sparse_1GiB_16MiB_data",
			totalSize: 1 << 30,
			dataBytes: 16 << 20,
			segments:  16,
		},
		{
			name:      "sparse_512MiB_128MiB_data",
			totalSize: 512 << 20,
			dataBytes: 128 << 20,
			segments:  32,
		},
		{
			name:      "dense_64MiB",
			totalSize: 64 << 20,
			dataBytes: 64 << 20,
			segments:  1,
		},
	}

	dir := b.TempDir()
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			path := filepath.Join(dir, tc.name+".raw")
			f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			if err := f.Truncate(tc.totalSize); err != nil {
				_ = f.Close()
				b.Fatal(err)
			}
			if tc.segments > 0 && tc.dataBytes > 0 {
				segLen := tc.dataBytes / int64(tc.segments)
				stride := tc.totalSize / int64(tc.segments)
				chunk := bytes.Repeat([]byte("silo-benchmark-block-0123456789!"), 2048) // 64 KiB
				for i := range tc.segments {
					off := int64(i) * stride
					for written := int64(0); written < segLen; {
						n := min(int64(len(chunk)), segLen-written)
						if _, err := f.WriteAt(chunk[:n], off+written); err != nil {
							_ = f.Close()
							b.Fatal(err)
						}
						written += n
					}
				}
			}
			if err := f.Sync(); err != nil {
				_ = f.Close()
				b.Fatal(err)
			}
			if err := f.Close(); err != nil {
				b.Fatal(err)
			}

			b.Run("sparse_sha256_v1", func(b *testing.B) {
				b.SetBytes(tc.totalSize)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if _, err := DigestFileSparseV1(path); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("flat_sha256", func(b *testing.B) {
				b.SetBytes(tc.totalSize)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if _, err := DigestFile(path); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func TestOpenPrivateFileAndReadBoundedRegularFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.jsonl")

	file, size, err := OpenPrivateFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY)
	if err != nil || size != 0 {
		t.Fatalf("OpenPrivateFile(create) = %v, size=%d", err, size)
	}
	if _, err := file.WriteString("hello"); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	_ = file.Close()

	data, err := ReadBoundedRegularFile(path, 5, true)
	if err != nil || string(data) != "hello" {
		t.Fatalf("ReadBoundedRegularFile(exact) = %q, %v", data, err)
	}
	if _, err := ReadBoundedRegularFile(path, 4, true); !errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("ReadBoundedRegularFile(over limit) = %v, want ErrFileTooLarge", err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenPrivateFile(path, os.O_RDWR); !errors.Is(err, ErrNotPrivateFile) {
		t.Fatalf("OpenPrivateFile(0644) = %v, want ErrNotPrivateFile", err)
	}
	if _, err := ReadBoundedRegularFile(path, 16, true); !errors.Is(err, ErrNotPrivateFile) {
		t.Fatalf("ReadBoundedRegularFile(0644 private) = %v, want ErrNotPrivateFile", err)
	}
	if _, err := ReadBoundedRegularFile(path, 16, false); err != nil {
		t.Fatalf("ReadBoundedRegularFile(0644 public) = %v", err)
	}
	link := filepath.Join(dir, "audit.link")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadBoundedRegularFile(link, 16, false); err == nil {
		t.Fatal("ReadBoundedRegularFile accepted symlink")
	}
}

func TestOpenRegularNonBlockAndConfinedDir(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	fifo := filepath.Join(dir, "pipe")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRegularNonBlock(fifo); !errors.Is(err, ErrNotRegularFile) {
		t.Fatalf("OpenRegularNonBlock(fifo) = %v, want ErrNotRegularFile", err)
	}

	parent, err := OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = parent.Close()
	}()
	sub, err := OpenConfinedDir(parent, "stage", true, 0o700)
	if err != nil {
		t.Fatalf("OpenConfinedDir(create) = %v", err)
	}
	if err := MkdirAt(sub, "op-1", 0o700); err != nil {
		_ = sub.Close()
		t.Fatalf("MkdirAt = %v", err)
	}
	_ = sub.Close()

	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dir, "escape")); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenConfinedDir(parent, "escape", false, 0o700); err == nil {
		t.Fatal("OpenConfinedDir followed symlink")
	}
}

func TestIsTransientIOError(t *testing.T) {
	t.Parallel()
	if IsTransientIOError(errors.New("bad manifest")) {
		t.Fatal("non-errno error reported as transient IO")
	}
	for _, definite := range []syscall.Errno{syscall.ENOENT, syscall.ENOTDIR, syscall.EISDIR, syscall.ELOOP} {
		if IsTransientIOError(definite) {
			t.Fatalf("%v reported as transient IO", definite)
		}
	}
	for _, transient := range []syscall.Errno{syscall.EIO, syscall.EACCES, syscall.EMFILE} {
		if !IsTransientIOError(transient) {
			t.Fatalf("%v not reported as transient IO", transient)
		}
	}
}
