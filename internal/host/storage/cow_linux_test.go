package storage

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsutil"
)

func TestCOWSavedTopologyRejectsEagerFallback(t *testing.T) {
	page := uint64(os.Getpagesize())
	for _, name := range []string{
		"valid",
		"adjacent",
		"missing",
		"unaligned",
		"range-mismatch",
		"address-overflow",
		"spanning",
		"overlap",
		"file-offset",
		"virtio-mem",
		"zone",
		"short-file",
		"empty",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			mappings := []cowRAMMapping{
				{
					GPA:    0,
					Size:   page,
					ZoneID: "mem0",
				},
				{
					GPA:    4 * page,
					Size:   page,
					ZoneID: "mem0",
				},
			}
			ranges := []cowMemoryRange{
				{
					GPA:    0,
					Length: page,
				},
				{
					GPA:    4 * page,
					Length: page,
				},
			}
			length := 2 * page
			switch name {
			case "adjacent":
				mappings[1].GPA, ranges[1].GPA = page, page
			case "unaligned":
				mappings[1].GPA++
				ranges[1].GPA = mappings[1].GPA
			case "range-mismatch":
				ranges[1].GPA++
			case "address-overflow":
				mappings[1].GPA = math.MaxUint64 - page + 1
				ranges[1].GPA = mappings[1].GPA
			case "spanning":
				ranges[0].Length = 2 * page
			case "overlap":
				mappings[1].GPA, ranges[1].GPA = 0, 0
			case "file-offset":
				mappings[0].FileOffset = page
			case "virtio-mem":
				mappings[0].VirtioMem = true
			case "zone":
				mappings[0].ZoneID = "other"
			case "short-file":
				length = page
			case "empty":
				ranges = nil
			}
			state := map[string]any{
				"memory_ranges": map[string]any{
					"data": ranges,
				},
				"guest_ram_mappings": mappings,
				"boot_ram":           2 * page,
				"current_ram":        2 * page,
			}
			stateJSON, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			snapshot := map[string]any{
				"snapshots": map[string]any{
					"memory-manager": map[string]any{
						"snapshot_data": map[string]any{
							"state": string(stateJSON),
						},
					},
				},
			}
			if name == "missing" {
				snapshot = map[string]any{
					"snapshots": map[string]any{},
				}
			}
			if err = fsutil.WriteJSON(filepath.Join(dir, "state.json"), snapshot); err != nil {
				t.Fatal(err)
			}
			file, err := os.Create(filepath.Join(dir, "memory-ranges"))
			if err != nil {
				t.Fatal(err)
			}
			err = file.Truncate(int64(length))
			file.Close()
			if err != nil {
				t.Fatal(err)
			}
			err = ValidateCOWTopology(dir, 2*page)
			valid := name == "valid" || name == "adjacent"
			if valid && err != nil {
				t.Fatal(err)
			}
			if !valid && err == nil {
				t.Fatal("ineligible saved topology accepted")
			}
		})
	}
}

func TestCOWActualMappingsRequireCompletePrivateBacking(t *testing.T) {
	sources := []struct {
		name string
		open func(t *testing.T) (*os.File, func() (COWBacking, error))
	}{
		{
			name: "memfd",
			open: func(t *testing.T) (*os.File, func() (COWBacking, error)) {
				t.Helper()
				fd, err := unix.MemfdCreate("cow-test", unix.MFD_CLOEXEC)
				if err != nil {
					t.Fatal(err)
				}
				file := os.NewFile(uintptr(fd), "backing")
				return file, func() (COWBacking, error) {
					return ResolveCOWBackingFile(file)
				}
			},
		},
		{
			name: "tempdir-file",
			open: func(t *testing.T) (*os.File, func() (COWBacking, error)) {
				t.Helper()
				path := filepath.Join(t.TempDir(), "memory-ranges")
				file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				return file, func() (COWBacking, error) {
					return ResolveCOWBacking(path)
				}
			},
		},
	}

	for _, src := range sources {
		t.Run(src.name, func(t *testing.T) {
			for _, name := range []string{"private", "shared", "partial", "eager-copy"} {
				t.Run(name, func(t *testing.T) {
					file, resolve := src.open(t)
					defer file.Close()
					size := 2 * os.Getpagesize()
					if err := file.Truncate(int64(size)); err != nil {
						t.Fatal(err)
					}
					backing, err := resolve()
					if err != nil {
						t.Fatal(err)
					}
					if name != "eager-copy" {
						flags, length := unix.MAP_PRIVATE, size
						if name == "shared" {
							flags = unix.MAP_SHARED
						}
						if name == "partial" {
							length /= 2
						}
						mapping, err := unix.Mmap(int(file.Fd()), 0, length, unix.PROT_READ|unix.PROT_WRITE, flags)
						if err != nil {
							t.Fatal(err)
						}
						defer unix.Munmap(mapping)
						mapping[0] = 42
						if name == "private" {
							var original [1]byte
							if _, err = file.ReadAt(original[:], 0); err != nil || original[0] != 0 {
								t.Fatal("private write changed retained backing", err)
							}
						}
					}
					err = VerifyCOWProcessMappings(os.Getpid(), backing)
					if name == "private" && err != nil {
						t.Fatal(err)
					}
					if name != "private" && err == nil {
						t.Fatal("non-COW or incomplete actual mappings accepted")
					}
				})
			}
		})
	}
}

func TestCOWMappingsDisambiguateBtrfsSubvolumeInodeCollisions(t *testing.T) {
	// Simulate Btrfs where stat returns subvolume anon_dev (0:44), while
	// /proc/PID/maps reports superblock s_dev (0:32) for two different
	// subvolumes sharing inode 257.
	backing := COWBacking{
		StatDev:            unix.Mkdev(0, 44),
		StatIno:            257,
		MapsDev:            unix.Mkdev(0, 32),
		MapsIno:            257,
		MapFileDev:         unix.Mkdev(0, 44),
		MapFileIno:         257,
		HasMapFileIdentity: true,
		Size:               0x2000,
	}
	mapsText := strings.Join([]string{
		"00400000-00402000 r--p 00000000 00:20 257 /other-subvol/file",
		"7f0000000000-7f0000002000 rw-p 00000000 00:20 257 /restore/memory-ranges",
	}, "\n") + "\n"

	var seenNames []string
	err := verifyCOWMappings(strings.NewReader(mapsText), backing, func(name string) (bool, error) {
		seenNames = append(seenNames, name)
		return name == "7f0000000000-7f0000002000", nil
	})
	if err != nil {
		t.Fatalf("expected matching subvolume VMA to succeed: %v", err)
	}
	if len(seenNames) != 2 || seenNames[0] != "400000-402000" || seenNames[1] != "7f0000000000-7f0000002000" {
		t.Fatalf("unexpected map_files names: %v", seenNames)
	}

	// Reject when only the wrong subvolume mapped the colliding inode number.
	wrongSubvol := "7f0000000000-7f0000002000 rw-p 00000000 00:20 257 /other-subvol/file\n"
	if err := verifyCOWMappings(strings.NewReader(wrongSubvol), backing, func(string) (bool, error) {
		return false, nil
	}); err == nil {
		t.Fatal("accepted VMA from colliding inode in a different subvolume")
	}

	// Reject zero-value backing identity so anonymous mappings (inode 0) never match.
	anonMaps := "7f0000000000-7f0000002000 rw-p 00000000 00:00 0\n"
	if err := VerifyCOWFileMappings(strings.NewReader(anonMaps), COWBacking{
		Size: 0x2000,
	}); err == nil {
		t.Fatal("accepted zero inode backing against anonymous mapping")
	}
}

func TestCOWBackingOnBtrfsSubvolume(t *testing.T) {
	requireBtrfs := os.Getenv("SANDBOX_REQUIRE_BTRFS_SUBVOL_TEST") == "1"
	dir := t.TempDir()
	path := filepath.Join(dir, "memory-ranges")
	size := 2 * os.Getpagesize()
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i%251 + 1)
	}
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil {
		t.Fatal(err)
	}
	if int64(fs.Type) != unix.BTRFS_SUPER_MAGIC {
		if requireBtrfs {
			t.Fatalf("expected Btrfs filesystem under %s, got fs_type=%#x", dir, fs.Type)
		}
		t.Skipf("TMPDIR %s is not on Btrfs (fs_type=%#x)", dir, fs.Type)
	}
	backing, err := ResolveCOWBacking(path)
	if err != nil {
		t.Fatal(err)
	}
	if backing.StatDev == backing.MapsDev {
		if requireBtrfs {
			t.Fatalf("expected Btrfs subvolume stat dev (%#x) to differ from /proc/PID/maps dev (%#x)", backing.StatDev, backing.MapsDev)
		}
		t.Skipf("Btrfs path %s reports matching stat/maps device (%#x)", dir, backing.StatDev)
	}
	if os.Geteuid() == 0 {
		if !backing.HasMapFileIdentity {
			t.Fatal("expected root ResolveCOWBacking to capture /proc/self/map_files identity")
		}
		if backing.MapFileDev != backing.StatDev || backing.MapFileIno != backing.StatIno {
			t.Fatalf("map_files identity (%#x:%d) did not match subvolume stat identity (%#x:%d)",
				backing.MapFileDev, backing.MapFileIno, backing.StatDev, backing.StatIno)
		}
	}

	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	mapped, err := unix.Mmap(int(file.Fd()), 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(mapped)
	if err := VerifyCOWProcessMappings(os.Getpid(), backing); err != nil {
		t.Fatalf("VerifyCOWProcessMappings failed on Btrfs subvolume: %v", err)
	}

	// Verify reflink copy hits FICLONE (no silent sparse-copy fallback) and produces
	// an independent inode with identical bytes.
	clonePath := filepath.Join(dir, "disk-clone.raw")
	reflinked, err := fsutil.CopyFileReflink(path, clonePath, 0o600)
	if err != nil {
		t.Fatalf("fsutil.CopyFileReflink on Btrfs subvolume failed: %v", err)
	}
	if !reflinked {
		t.Fatal("expected fsutil.CopyFileReflink to use FICLONE reflink on Btrfs subvolume, fell back to copy")
	}
	srcInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	cloneInfo, err := os.Stat(clonePath)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(srcInfo, cloneInfo) {
		t.Fatal("CopyFile produced a hardlink instead of an independent inode")
	}
	gotBytes, err := os.ReadFile(clonePath)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBytes) != string(payload) {
		t.Fatal("CopyFile contents mismatch on Btrfs subvolume")
	}
}

func TestVerifyCOWMappingsMapFilesPermissionPolicy(t *testing.T) {
	t.Parallel()
	const mapsLine = "7f0000000000-7f0000002000 rw-p 00000000 00:30 256 /var/lib/silo/snapshots/s1/memory-ranges\n"
	mapsDev := unix.Mkdev(0, 0x30)
	epermStat := func(string) (unix.Stat_t, error) {
		return unix.Stat_t{}, unix.EPERM
	}

	// Divergent StatDev != MapsDev (Btrfs subvolumes): EPERM on map_files must fail closed.
	btrfsBacking := COWBacking{
		StatDev:            unix.Mkdev(0, 0x32),
		StatIno:            256,
		MapsDev:            mapsDev,
		MapsIno:            256,
		MapFileDev:         unix.Mkdev(0, 0x32),
		MapFileIno:         256,
		HasMapFileIdentity: true,
		Size:               0x2000,
	}
	if err := verifyCOWMappings(strings.NewReader(mapsLine), btrfsBacking, newMapFileMatcher(1234, btrfsBacking, epermStat)); err == nil {
		t.Fatal("expected EPERM on map_files with divergent StatDev!=MapsDev to fail closed")
	}

	// Same StatDev == MapsDev (ext4/XFS): EPERM on map_files falls back to (MapsDev, MapsIno).
	sameDevBacking := btrfsBacking
	sameDevBacking.StatDev = mapsDev
	sameDevBacking.MapFileDev = mapsDev
	if err := verifyCOWMappings(strings.NewReader(mapsLine), sameDevBacking, newMapFileMatcher(1234, sameDevBacking, epermStat)); err != nil {
		t.Fatalf("expected EPERM fallback when StatDev==MapsDev, got %v", err)
	}
}
