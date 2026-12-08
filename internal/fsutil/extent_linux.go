package fsutil

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	// Linux <linux/fiemap.h> ioctl and flags.
	ioctlFIEMAP          = 0xC020660B // _IOWR('f', 11, struct fiemap)
	fiemapFlagSync       = 0x00000001
	fiemapExtentLast     = 0x00000001
	fiemapExtentShared   = 0x00002000
	fiemapExtentsPerCall = 256
	fiemapMaxIterations  = 4096
)

type fiemapHeader struct {
	Start         uint64
	Length        uint64
	Flags         uint32
	MappedExtents uint32
	ExtentCount   uint32
	Reserved      uint32
}

type fiemapExtent struct {
	Logical    uint64
	Physical   uint64
	Length     uint64
	Reserved64 [2]uint64
	Flags      uint32
	Reserved32 [3]uint32
}

type fiemapBatch struct {
	Header  fiemapHeader
	Extents [fiemapExtentsPerCall]fiemapExtent
}

// FileExtentStats summarizes logical size, block allocation, and FIEMAP
// shared vs. exclusive extent coverage for a regular file.
type FileExtentStats struct {
	LogicalBytes   int64 `json:"logical_bytes"`
	AllocatedBytes int64 `json:"allocated_bytes"`
	SharedBytes    int64 `json:"shared_bytes"`
	ExclusiveBytes int64 `json:"exclusive_bytes"`
	ExtentCount    int   `json:"extent_count"`
	FIEMAPOK       bool  `json:"fiemap_ok"`
}

// ExclusiveRatio returns the fraction of mapped extent bytes that are exclusive
// (not shared via reflink). Returns 0 when FIEMAP data is unavailable or empty.
func (s FileExtentStats) ExclusiveRatio() float64 {
	total := s.SharedBytes + s.ExclusiveBytes
	if !s.FIEMAPOK || total <= 0 {
		return 0
	}
	return float64(s.ExclusiveBytes) / float64(total)
}

// InspectFileExtents queries fstat(2) block allocation and Linux FS_IOC_FIEMAP
// to distinguish shared (reflinked) from exclusive extents on a regular file.
// When the filesystem does not support FIEMAP, FIEMAPOK is false and err is nil.
func InspectFileExtents(path string) (FileExtentStats, error) {
	file, st, err := openRegularNoFollow(path)
	if err != nil {
		return FileExtentStats{}, err
	}
	defer func() {
		_ = file.Close()
	}()
	fd := int(file.Fd())
	stats := FileExtentStats{
		LogicalBytes:   st.Size,
		AllocatedBytes: st.Blocks * 512,
	}
	if st.Size <= 0 {
		stats.FIEMAPOK = true
		return stats, nil
	}

	logicalSize := uint64(st.Size)
	var batch fiemapBatch
	var nextStart uint64
	complete := false

	for iter := 0; iter < fiemapMaxIterations && nextStart < logicalSize; iter++ {
		errno := queryFIEMAPBatch(fd, &batch, nextStart, logicalSize-nextStart)
		if errno != 0 {
			if isFIEMAPUnsupported(errno) {
				stats.FIEMAPOK = false
				return stats, nil
			}
			return FileExtentStats{}, errno
		}
		mapped := int(batch.Header.MappedExtents)
		if mapped == 0 {
			complete = true
			break
		}
		if mapped > fiemapExtentsPerCall {
			mapped = fiemapExtentsPerCall
		}
		advanced, lastSeen := accumulateFIEMAPExtents(&stats, batch.Extents[:mapped], nextStart, logicalSize)
		if lastSeen {
			complete = true
			break
		}
		if advanced <= nextStart {
			break
		}
		nextStart = advanced
	}
	if nextStart >= logicalSize {
		complete = true
	}
	if !complete {
		// Truncated FIEMAP walk (e.g., hit fiemapMaxIterations): degrade cleanly
		// rather than returning skewed shared/exclusive ratios.
		stats.SharedBytes = 0
		stats.ExclusiveBytes = 0
		stats.ExtentCount = 0
		stats.FIEMAPOK = false
		return stats, nil
	}
	stats.FIEMAPOK = true
	return stats, nil
}

func queryFIEMAPBatch(fd int, batch *fiemapBatch, start, length uint64) unix.Errno {
	batch.Header = fiemapHeader{
		Start:       start,
		Length:      length,
		Flags:       fiemapFlagSync,
		ExtentCount: fiemapExtentsPerCall,
	}
	_, _, errno := unix.Syscall(
		unix.SYS_IOCTL,
		uintptr(fd),
		uintptr(ioctlFIEMAP),
		uintptr(unsafe.Pointer(batch)),
	)
	return errno
}

func isFIEMAPUnsupported(errno unix.Errno) bool {
	return errors.Is(errno, unix.EOPNOTSUPP) ||
		errors.Is(errno, unix.ENOTTY) ||
		errors.Is(errno, unix.EINVAL) ||
		errors.Is(errno, unix.ENOSYS)
}

func accumulateFIEMAPExtents(stats *FileExtentStats, extents []fiemapExtent, nextStart, logicalSize uint64) (uint64, bool) {
	lastSeen := false
	advanced := nextStart
	for _, ext := range extents {
		if ext.Flags&fiemapExtentLast != 0 {
			lastSeen = true
		}
		if ext.Length == 0 {
			continue
		}
		extEnd := ext.Logical + ext.Length
		if extEnd < ext.Logical {
			extEnd = logicalSize
		}
		if extEnd > advanced {
			advanced = extEnd
		}
		if ext.Logical >= logicalSize {
			continue
		}
		clampedStart := max(ext.Logical, nextStart)
		clampedEnd := min(extEnd, logicalSize)
		if clampedEnd <= clampedStart {
			continue
		}
		contrib := int64(clampedEnd - clampedStart)
		if ext.Flags&fiemapExtentShared != 0 {
			stats.SharedBytes += contrib
		} else {
			stats.ExclusiveBytes += contrib
		}
		stats.ExtentCount++
	}
	return advanced, lastSeen
}

// ReflinkStatus classifies whether FICLONE works between two directories.
type ReflinkStatus string

const (
	ReflinkSupported   ReflinkStatus = "supported"
	ReflinkUnsupported ReflinkStatus = "unsupported"
	ReflinkCrossDevice ReflinkStatus = "cross-device"
)

// ProbeReflink tests whether the kernel supports FICLONE from a temporary
// allocated 1-page file in srcDir to a temporary file in dstDir.
func ProbeReflink(srcDir, dstDir string) (ReflinkStatus, error) {
	pageSize := os.Getpagesize()
	src, err := os.CreateTemp(srcDir, ".silo-reflink-src-*")
	if err != nil {
		return "", err
	}
	srcName := src.Name()
	defer func() {
		_ = src.Close()
		_ = os.Remove(srcName)
	}()
	if _, err := src.Write(bytes.Repeat([]byte{0x5a}, pageSize)); err != nil {
		return "", err
	}
	if err := src.Sync(); err != nil {
		return "", err
	}
	dst, err := os.CreateTemp(dstDir, ".silo-reflink-dst-*")
	if err != nil {
		return "", err
	}
	dstName := dst.Name()
	defer func() {
		_ = dst.Close()
		_ = os.Remove(dstName)
	}()
	err = unix.IoctlFileClone(int(dst.Fd()), int(src.Fd()))
	switch {
	case err == nil:
		return ReflinkSupported, nil
	case errors.Is(err, unix.EXDEV):
		return ReflinkCrossDevice, nil
	case errors.Is(err, unix.EOPNOTSUPP), errors.Is(err, unix.EINVAL), errors.Is(err, unix.ENOSYS):
		return ReflinkUnsupported, nil
	default:
		return "", err
	}
}

// ProbeHardlink tests whether a POSIX hardlink can be created from a temporary
// file in srcDir into dstDir, verifying they share a mount/filesystem boundary.
func ProbeHardlink(srcDir, dstDir string) error {
	src, err := os.CreateTemp(srcDir, ".silo-link-src-*")
	if err != nil {
		return err
	}
	srcName := src.Name()
	if closeErr := src.Close(); closeErr != nil {
		_ = os.Remove(srcName)
		return closeErr
	}
	defer func() {
		_ = os.Remove(srcName)
	}()
	dstName := filepath.Join(dstDir, ".silo-link-dst-"+filepath.Base(srcName))
	if err := os.Link(srcName, dstName); err != nil {
		return err
	}
	return os.Remove(dstName)
}
