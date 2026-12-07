package fsutil

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

const (
	// DigestPrefixSHA256 identifies standard full-file SHA-256 digests.
	DigestPrefixSHA256 = "sha256:"
	// DigestPrefixSparseV1 identifies canonical 64 KiB fixed-block sparse SHA-256 digests.
	DigestPrefixSparseV1 = "sparse-sha256-v1:"

	sparseDigestDomain = "silo-sparse-sha256-v1\x00"
	sparseDigestBlock  = int64(64 << 10)
	sparseTagEOF       = byte(0x00)
	sparseTagBlock     = byte(0x01)
)

// DigestFileSparseV1 computes the canonical "sparse-sha256-v1:<hex>" digest of
// a regular file. The file is partitioned into fixed 64 KiB logical blocks; any
// block whose bytes are all zero is omitted regardless of whether the filesystem
// stores it as a sparse hole or allocated zero blocks.
func DigestFileSparseV1(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = file.Close()
	}()
	return DigestFileSparseV1FD(file)
}

// DigestFileSparseV1FD computes the canonical "sparse-sha256-v1:<hex>" digest
// directly from an already-opened regular file descriptor without mutating its
// read/write offset via pread (ReadAt). SEEK_DATA/SEEK_HOLE is used as a fast
// path to skip kernel holes in O(1); unsupported filesystems fall back to full
// 64 KiB block scanning with identical output.
func DigestFileSparseV1FD(file *os.File) (string, error) {
	return digestFileSparseV1FD(file, true)
}

func digestFileSparseV1FD(file *os.File, useSeekHole bool) (string, error) {
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("not a regular file: %s", file.Name())
	}
	size := info.Size()
	if size < 0 {
		return "", fmt.Errorf("negative file size: %d", size)
	}
	fd := int(file.Fd())
	_ = unix.Fadvise(fd, 0, 0, unix.FADV_SEQUENTIAL)

	h := sha256.New()
	var fileHdr [len(sparseDigestDomain) + 8 + 4]byte
	copy(fileHdr[:], sparseDigestDomain)
	binary.LittleEndian.PutUint64(fileHdr[len(sparseDigestDomain):], uint64(size))
	binary.LittleEndian.PutUint32(fileHdr[len(sparseDigestDomain)+8:], uint32(sparseDigestBlock))
	_, _ = h.Write(fileHdr[:])

	totalBlocks := (size + sparseDigestBlock - 1) / sparseDigestBlock
	buf := make([]byte, sparseDigestBlock)
	var recHdr [1 + 8 + 4]byte
	var nonZeroCount uint64

	hashBlock := func(blockIdx int64) error {
		offset := blockIdx * sparseDigestBlock
		want := min(sparseDigestBlock, size-offset)
		n, err := file.ReadAt(buf[:want], offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if int64(n) != want {
			return io.ErrUnexpectedEOF
		}
		if isAllZero(buf[:want]) {
			return nil
		}
		recHdr[0] = sparseTagBlock
		binary.LittleEndian.PutUint64(recHdr[1:9], uint64(blockIdx))
		binary.LittleEndian.PutUint32(recHdr[9:13], uint32(want))
		_, _ = h.Write(recHdr[:])
		_, _ = h.Write(buf[:want])
		nonZeroCount++
		return nil
	}

	hashRange := func(firstBlock, lastBlock int64) error {
		for b := firstBlock; b <= lastBlock; b++ {
			if err := hashBlock(b); err != nil {
				return err
			}
		}
		return nil
	}

	if !useSeekHole {
		if totalBlocks > 0 {
			if err := hashRange(0, totalBlocks-1); err != nil {
				return "", err
			}
		}
	} else {
		for nextBlock := int64(0); nextBlock < totalBlocks; {
			pos := nextBlock * sparseDigestBlock
			data, err := unix.Seek(fd, pos, unix.SEEK_DATA)
			if errors.Is(err, syscall.ENXIO) {
				break
			}
			if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.ENOSYS) {
				if err := hashRange(nextBlock, totalBlocks-1); err != nil {
					return "", err
				}
				break
			}
			if err != nil {
				return "", err
			}
			if data >= size {
				break
			}
			firstBlock := max(data/sparseDigestBlock, nextBlock)
			hole, err := unix.Seek(fd, data, unix.SEEK_HOLE)
			if err != nil || hole > size {
				hole = size
			}
			if hole <= data {
				if err := hashRange(firstBlock, totalBlocks-1); err != nil {
					return "", err
				}
				break
			}
			lastBlock := (hole - 1) / sparseDigestBlock
			if err := hashRange(firstBlock, lastBlock); err != nil {
				return "", err
			}
			nextBlock = lastBlock + 1
		}
	}

	var trailer [1 + 8]byte
	trailer[0] = sparseTagEOF
	binary.LittleEndian.PutUint64(trailer[1:9], nonZeroCount)
	_, _ = h.Write(trailer[:])
	return DigestPrefixSparseV1 + hex.EncodeToString(h.Sum(nil)), nil
}

// DigestFileBySchemeFD computes the digest of an open regular file using the
// algorithm named by expected's prefix ("sha256:" or "sparse-sha256-v1:").
// Unknown or empty prefixes fail closed.
func DigestFileBySchemeFD(file *os.File, expected string) (string, error) {
	switch {
	case strings.HasPrefix(expected, DigestPrefixSHA256):
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return "", err
		}
		h := sha256.New()
		if _, err := io.Copy(h, file); err != nil {
			return "", err
		}
		return DigestPrefixSHA256 + hex.EncodeToString(h.Sum(nil)), nil
	case strings.HasPrefix(expected, DigestPrefixSparseV1):
		return DigestFileSparseV1FD(file)
	default:
		return "", fmt.Errorf("unsupported digest scheme")
	}
}

// VerifyFileDigest opens path without following symlinks, verifies it is a
// regular file, computes its digest according to expected's prefix, and checks
// for an exact match.
func VerifyFileDigest(path, expected string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() {
		_ = file.Close()
	}()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("not a regular file: %s", path)
	}
	got, err := DigestFileBySchemeFD(file, expected)
	if err != nil {
		return err
	}
	if got != expected {
		return fmt.Errorf("checksum mismatch")
	}
	return nil
}

func isAllZero(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}
