package storage

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unsafe"

	"golang.org/x/sys/unix"
)

type cowRAMMapping struct {
	GPA        uint64 `json:"gpa"`
	Size       uint64 `json:"size"`
	ZoneID     string `json:"zone_id"`
	VirtioMem  bool   `json:"virtio_mem"`
	FileOffset uint64 `json:"file_offset"`
}
type cowMemoryRange struct {
	GPA    uint64 `json:"gpa"`
	Length uint64 `json:"length"`
}

type cowMemoryManagerState struct {
	MemoryRanges struct {
		Data []cowMemoryRange `json:"data"`
	} `json:"memory_ranges"`
	Mappings   []cowRAMMapping `json:"guest_ram_mappings"`
	BootRAM    uint64          `json:"boot_ram"`
	CurrentRAM uint64          `json:"current_ram"`
}

func loadCOWMemoryState(dir string) (cowMemoryManagerState, error) {
	file, err := os.Open(filepath.Join(dir, "state.json"))
	if err != nil {
		return cowMemoryManagerState{}, err
	}
	defer func() {
		_ = file.Close()
	}()
	data, err := io.ReadAll(io.LimitReader(file, (64<<20)+1))
	if err != nil {
		return cowMemoryManagerState{}, err
	}
	if len(data) > 64<<20 {
		return cowMemoryManagerState{}, errors.New("snapshot state exceeds validation limit")
	}
	var snapshot struct {
		Snapshots map[string]struct {
			Data *struct {
				State string `json:"state"`
			} `json:"snapshot_data"`
		} `json:"snapshots"`
	}
	if err = json.Unmarshal(data, &snapshot); err != nil {
		return cowMemoryManagerState{}, errors.New("invalid snapshot state")
	}
	manager := snapshot.Snapshots["memory-manager"]
	if manager.Data == nil {
		return cowMemoryManagerState{}, errors.New("snapshot memory manager state missing")
	}
	var state cowMemoryManagerState
	if err = json.Unmarshal([]byte(manager.Data.State), &state); err != nil {
		return cowMemoryManagerState{}, errors.New("invalid saved RAM topology")
	}
	return state, nil
}

// These fields mirror the pinned CH MemoryManagerSnapshotData and SnapshotData.
// Static private RAM snapshots must contain one full range per anonymous region;
// this excludes every saved-range condition that triggers CH's eager fallback.
// ValidateCOWTopology rejects saved layouts that permit eager-copy fallback.
func ValidateCOWTopology(dir string, memoryBytes uint64) error {
	state, err := loadCOWMemoryState(dir)
	if err != nil {
		return err
	}
	if state.BootRAM != memoryBytes || state.CurrentRAM != memoryBytes || len(state.Mappings) == 0 ||
		len(state.Mappings) != len(state.MemoryRanges.Data) {
		return errors.New("COW requires complete static RAM ranges")
	}
	page := uint64(os.Getpagesize())
	sort.Slice(
		state.Mappings,
		func(i, j int) bool {
			return state.Mappings[i].GPA < state.Mappings[j].GPA
		},
	)
	var total, previousEnd uint64
	for i, mapping := range state.Mappings {
		if mapping.VirtioMem || mapping.ZoneID != "mem0" || mapping.FileOffset != 0 {
			return errors.New("COW requires static mem0 RAM regions with zero file offset")
		}
		if mapping.Size == 0 || mapping.GPA%page != 0 || mapping.Size%page != 0 {
			return errors.New("COW RAM region must be nonempty and page-aligned")
		}
		end := mapping.GPA + mapping.Size
		if end < mapping.GPA {
			return errors.New("COW RAM region end overflows guest address space")
		}
		if mapping.GPA < previousEnd {
			return errors.New("COW RAM regions overlap")
		}
		saved := state.MemoryRanges.Data[i]
		if saved.GPA != mapping.GPA || saved.Length != mapping.Size {
			return errors.New("saved range does not cover one private RAM region")
		}
		if total+mapping.Size < total {
			return errors.New("total COW RAM size overflows")
		}
		total += mapping.Size
		previousEnd = end
	}
	info, err := os.Stat(filepath.Join(dir, "memory-ranges"))
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || total != memoryBytes || uint64(info.Size()) != total {
		return errors.New("COW memory file length does not match saved ranges")
	}
	return nil
}

// COWBacking describes the kernel-visible identity of a COW memory backing
// file as reported by both fstat and /proc/PID/maps. On filesystems such as
// Btrfs subvolumes or overlayfs, /proc/PID/maps reports the underlying
// superblock device rather than the path's stat device, so MapsDev/MapsIno are
// resolved directly from a brief read-only private mapping of the backing fd.
type COWBacking struct {
	StatDev            uint64
	StatIno            uint64
	MapsDev            uint64
	MapsIno            uint64
	MapFileDev         uint64
	MapFileIno         uint64
	HasMapFileIdentity bool
	Size               uint64
}

type procMapEntry struct {
	start  uint64
	end    uint64
	perms  string
	offset uint64
	dev    uint64
	inode  uint64
}

func (e procMapEntry) mapFileName() string {
	return fmt.Sprintf("%x-%x", e.start, e.end)
}

// ResolveCOWBacking opens path without following symlinks and resolves its
// fstat and /proc/PID/maps backing identity.
func ResolveCOWBacking(path string) (COWBacking, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return COWBacking{}, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() {
		_ = file.Close()
	}()
	return ResolveCOWBackingFile(file)
}

// ResolveCOWBackingFile resolves the fstat and /proc/PID/maps backing identity
// of an open regular file without reading or faulting its pages.
func ResolveCOWBackingFile(file *os.File) (COWBacking, error) {
	var st unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &st); err != nil {
		return COWBacking{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size <= 0 {
		return COWBacking{}, errors.New("COW backing must be a nonempty regular file")
	}
	mapped, err := unix.Mmap(int(file.Fd()), 0, os.Getpagesize(), unix.PROT_READ, unix.MAP_PRIVATE)
	if err != nil {
		return COWBacking{}, err
	}
	defer func() {
		_ = unix.Munmap(mapped)
	}()
	addr := uint64(uintptr(unsafe.Pointer(&mapped[0])))
	maps, err := os.Open("/proc/self/maps")
	if err != nil {
		return COWBacking{}, err
	}
	defer func() {
		_ = maps.Close()
	}()
	entry, found, err := findMapEntryForAddress(maps, addr)
	if err != nil {
		return COWBacking{}, err
	}
	if !found || entry.inode == 0 {
		return COWBacking{}, errors.New("COW backing probe mapping missing from /proc/self/maps")
	}
	backing := COWBacking{
		StatDev: uint64(st.Dev),
		StatIno: st.Ino,
		MapsDev: entry.dev,
		MapsIno: entry.inode,
		Size:    uint64(st.Size),
	}
	var mf unix.Stat_t
	if err := unix.Stat(filepath.Join("/proc/self/map_files", entry.mapFileName()), &mf); err == nil {
		backing.MapFileDev = uint64(mf.Dev)
		backing.MapFileIno = mf.Ino
		backing.HasMapFileIdentity = true
	}
	return backing, nil
}

func parseProcMapLine(line string) (procMapEntry, error) {
	fields := strings.Fields(line)
	if len(fields) < 5 {
		return procMapEntry{}, errors.New("invalid process map entry")
	}
	startText, endText, ok := strings.Cut(fields[0], "-")
	if !ok {
		return procMapEntry{}, errors.New("invalid process map range")
	}
	start, err := strconv.ParseUint(startText, 16, 64)
	if err != nil {
		return procMapEntry{}, err
	}
	end, err := strconv.ParseUint(endText, 16, 64)
	if err != nil {
		return procMapEntry{}, err
	}
	offset, err := strconv.ParseUint(fields[2], 16, 64)
	if err != nil {
		return procMapEntry{}, err
	}
	majorText, minorText, ok := strings.Cut(fields[3], ":")
	if !ok {
		return procMapEntry{}, errors.New("invalid process map device")
	}
	major, err := strconv.ParseUint(majorText, 16, 32)
	if err != nil {
		return procMapEntry{}, err
	}
	minor, err := strconv.ParseUint(minorText, 16, 32)
	if err != nil {
		return procMapEntry{}, err
	}
	inode, err := strconv.ParseUint(fields[4], 10, 64)
	if err != nil {
		return procMapEntry{}, err
	}
	return procMapEntry{
		start:  start,
		end:    end,
		perms:  fields[1],
		offset: offset,
		dev:    unix.Mkdev(uint32(major), uint32(minor)),
		inode:  inode,
	}, nil
}

func findMapEntryForAddress(maps io.Reader, addr uint64) (procMapEntry, bool, error) {
	scanner := bufio.NewScanner(maps)
	for scanner.Scan() {
		entry, err := parseProcMapLine(scanner.Text())
		if err != nil {
			return procMapEntry{}, false, err
		}
		if entry.start <= addr && addr < entry.end {
			return entry, true, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return procMapEntry{}, false, err
	}
	return procMapEntry{}, false, nil
}

// VerifyCOWFileMappings verifies that the actual retained backing is mapped
// MAP_PRIVATE writable over every saved byte. An accepted API request alone
// cannot establish that CH avoided eager copying.
func VerifyCOWFileMappings(maps io.Reader, backing COWBacking) error {
	return verifyCOWMappings(maps, backing, nil)
}

// VerifyCOWProcessMappings verifies /proc/<pid>/maps against backing. When
// map_files identity was captured (typically under CAP_SYS_ADMIN or
// CAP_CHECKPOINT_RESTORE), each matching VMA is also verified through
// /proc/<pid>/map_files/<start>-<end> to rule out cross-subvolume inode
// collisions on filesystems such as Btrfs.
func VerifyCOWProcessMappings(pid int, backing COWBacking) error {
	if pid <= 0 {
		return errors.New("invalid process id for COW mapping verification")
	}
	procBase := fmt.Sprintf("/proc/%d", pid)
	maps, err := os.Open(filepath.Join(procBase, "maps"))
	if err != nil {
		return err
	}
	defer func() {
		_ = maps.Close()
	}()
	var matchMapFile func(string) (bool, error)
	if backing.HasMapFileIdentity {
		mapFilesDir := filepath.Join(procBase, "map_files")
		matchMapFile = newMapFileMatcher(pid, backing, func(name string) (unix.Stat_t, error) {
			var mf unix.Stat_t
			err := unix.Stat(filepath.Join(mapFilesDir, name), &mf)
			return mf, err
		})
	}
	return verifyCOWMappings(maps, backing, matchMapFile)
}

func newMapFileMatcher(pid int, backing COWBacking, statFn func(name string) (unix.Stat_t, error)) func(string) (bool, error) {
	divergentDev := backing.StatDev != backing.MapsDev
	return func(name string) (bool, error) {
		mf, err := statFn(name)
		if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
			if divergentDev {
				// On filesystems where /proc/PID/maps collapses subvolumes onto one
				// shared superblock dev (e.g. Btrfs), losing map_files access breaks
				// cross-subvolume disambiguation; fail closed instead of accepting.
				return false, fmt.Errorf("cannot verify /proc/%d/map_files/%s on divergent-dev filesystem: %w", pid, name, err)
			}
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return uint64(mf.Dev) == backing.MapFileDev && mf.Ino == backing.MapFileIno, nil
	}
}

func verifyCOWMappings(maps io.Reader, backing COWBacking, matchMapFile func(string) (bool, error)) error {
	if backing.MapsIno == 0 || backing.Size == 0 {
		return errors.New("invalid COW backing identity")
	}
	type extent struct {
		offset uint64
		end    uint64
	}
	var extents []extent
	scanner := bufio.NewScanner(maps)
	for scanner.Scan() {
		entry, err := parseProcMapLine(scanner.Text())
		if err != nil {
			return err
		}
		if entry.inode != backing.MapsIno || entry.dev != backing.MapsDev {
			continue
		}
		if matchMapFile != nil {
			matched, err := matchMapFile(entry.mapFileName())
			if err != nil {
				return err
			}
			if !matched {
				continue
			}
		}
		if entry.perms != "rw-p" {
			return errors.New("COW backing is not mapped private writable")
		}
		if entry.end <= entry.start || entry.end-entry.start > backing.Size || entry.offset > backing.Size-(entry.end-entry.start) {
			return errors.New("COW mapping exceeds retained memory file")
		}
		extents = append(extents, extent{entry.offset, entry.offset + entry.end - entry.start})
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	sort.Slice(
		extents,
		func(i, j int) bool {
			return extents[i].offset < extents[j].offset
		},
	)
	var covered uint64
	for _, extent := range extents {
		if extent.offset != covered {
			return errors.New("COW memory mappings have gaps or aliases")
		}
		covered = extent.end
	}
	if covered != backing.Size {
		return errors.New("VMM did not map the complete retained COW backing")
	}
	return nil
}
