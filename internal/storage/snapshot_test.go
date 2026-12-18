package storage

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func snapshotFixture(t *testing.T) (*HostManager, SealSnapshotRequest, VerifySnapshotRequest) {
	t.Helper()
	cfg := Config{
		DataDir:           t.TempDir(),
		HostArch:          runtime.GOARCH,
		CompatFingerprint: "host-v1",
	}
	m, err := NewHostManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	req := stageSnapshotInputs(t, m)
	t.Cleanup(func() {
		if err := removeTree(filepath.Join(m.layout.SnapshotsDir(), req.SnapshotID)); err != nil {
			t.Error(err)
		}
	})
	return m, req, VerifySnapshotRequest{
		SnapshotID:                req.SnapshotID,
		ExpectedImageDigest:       req.ImageDigest,
		ExpectedShape:             req.Shape,
		ExpectedArch:              cfg.HostArch,
		ExpectedCompatFingerprint: cfg.CompatFingerprint,
	}
}

func stageSnapshotInputs(t *testing.T, m *HostManager) SealSnapshotRequest {
	t.Helper()
	stage, err := m.layout.NewStagingDir("capture-")
	if err != nil {
		t.Fatal(err)
	}
	disk, err := m.layout.InstanceWritablePath("parent")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(disk), 0o700); err != nil {
		t.Fatal(err)
	}
	req := SealSnapshotRequest{
		SnapshotID:  "capture",
		ImageDigest: "sha256:" + strings.Repeat("a", 64),
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 128,
			DiskMiB:   64,
		},
		StagingDir:            stage,
		ConfigFile:            "config.json",
		StateFile:             "state.json",
		MemoryFile:            "memory-ranges",
		SourceWritablePath:    disk,
		HostCompatFingerprint: m.cfg.CompatFingerprint,
	}
	for _, path := range []string{
		disk,
		filepath.Join(stage, req.ConfigFile),
		filepath.Join(stage, req.StateFile),
		filepath.Join(stage, req.MemoryFile),
	} {
		if err := os.WriteFile(path, []byte(filepath.Base(path)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return req
}

func sealedSnapshotFixture(t *testing.T) (*HostManager, SnapshotArtifact, VerifySnapshotRequest) {
	t.Helper()
	m, req, verify := snapshotFixture(t)
	a, err := m.SealSnapshot(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return m, a, verify
}

func TestSnapshotRecoverySweepsOnlyUnpublishedCopies(t *testing.T) {
	m, req, verify := snapshotFixture(t)
	a, err := m.SealSnapshot(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	// Recreate the last durable state before the publishing rename.
	orphan := filepath.Join(m.layout.SnapshotsDir(), ".snapshot-interrupted")
	if err := os.Rename(filepath.Join(m.layout.DataDir, a.Meta.Dir), orphan); err != nil {
		t.Fatal(err)
	}
	if _, err := m.SealSnapshot(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := m.CleanStaging(t.Context()); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(m.layout.SnapshotsDir())
	if err != nil || len(entries) != 1 || entries[0].Name() != req.SnapshotID {
		t.Fatalf("unexpected snapshot tree after recovery: %v, %v", entries, err)
	}
	if _, err := m.VerifySnapshotCompat(t.Context(), verify); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRejectsStaleHostExpectations(t *testing.T) {
	m, _, verify := sealedSnapshotFixture(t)
	cfg := m.cfg
	cfg.CompatFingerprint += "-upgraded"
	upgraded, err := NewHostManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	requireSnapshotMismatch(t, upgraded, verify)
	verify.ExpectedCompatFingerprint = cfg.CompatFingerprint
	requireSnapshotMismatch(t, m, verify)
}

func TestSnapshotSurvivesParentWritesAndDuplicatePublish(t *testing.T) {
	m, req, verify := snapshotFixture(t)
	a, err := m.SealSnapshot(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{req.SourceWritablePath, filepath.Join(req.StagingDir, req.MemoryFile)} {
		if err := os.WriteFile(path, []byte("resumed"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.SealSnapshot(t.Context(), req); err == nil {
		t.Fatal("replaced committed snapshot")
	}
	manifest, err := m.VerifySnapshotCompat(t.Context(), verify)
	if err != nil || manifest != a.Manifest {
		t.Fatalf("committed snapshot changed: %+v, %v", manifest, err)
	}
	var size uint64
	for path, original := range map[string]string{
		a.Meta.ConfigPath:   req.ConfigFile,
		a.Meta.StatePath:    req.StateFile,
		a.Meta.MemoryPath:   req.MemoryFile,
		a.Meta.WritablePath: filepath.Base(req.SourceWritablePath),
	} {
		data, err := os.ReadFile(filepath.Join(m.layout.DataDir, path))
		if err != nil || string(data) != original {
			t.Fatalf("%s: got %q, %v", path, data, err)
		}
		size += uint64(len(data))
	}
	if a.SizeBytes != size || manifest.Memory.SHA256 != fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(req.MemoryFile))) {
		t.Fatalf("incorrect payload accounting or checksum: %+v", a)
	}
	entries, err := os.ReadDir(m.layout.SnapshotsDir())
	if err != nil || len(entries) != 1 || entries[0].Name() != req.SnapshotID {
		t.Fatalf("unexpected publication residue: %v, %v", entries, err)
	}
}

func requireSnapshotMismatch(t *testing.T, m *HostManager, req VerifySnapshotRequest) {
	t.Helper()
	_, err := m.VerifySnapshotCompat(t.Context(), req)
	if domain, ok := types.AsDomainError(err); !ok || domain.Code != types.ErrCodeIncompatible {
		t.Fatalf("expected Incompatible, got %v", err)
	}
}

func TestSnapshotRequiresReadOnlyTree(t *testing.T) {
	m, a, verify := sealedSnapshotFixture(t)
	for _, rel := range []string{
		a.Meta.Dir,
		a.Meta.ManifestPath,
		a.Meta.ConfigPath,
		a.Meta.MemoryPath,
		a.Meta.StatePath,
		a.Meta.WritablePath,
	} {
		path := filepath.Join(m.layout.DataDir, rel)
		info, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		want := os.FileMode(0o400)
		if rel == a.Meta.Dir {
			want = os.ModeDir | 0o500
		}
		if info.Mode() != want {
			t.Fatalf("%s mode %v, want %v", rel, info.Mode(), want)
		}
		if err := os.Chmod(path, want|0o200); err != nil {
			t.Fatal(err)
		}
		requireSnapshotMismatch(t, m, verify)
		if err := os.Chmod(path, want); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSnapshotRejectsSameLengthCorruption(t *testing.T) {
	for _, name := range []string{"config.json", "state.json", "memory-ranges", "writable.ext4"} {
		t.Run(name, func(t *testing.T) {
			m, a, verify := sealedSnapshotFixture(t)
			path := filepath.Join(m.layout.DataDir, a.Meta.Dir, name)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data[0] ^= 1
			rewriteSnapshotFile(t, path, data)
			requireSnapshotMismatch(t, m, verify)
		})
	}
}

func rewriteSnapshotFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRejectsManifestMismatch(t *testing.T) {
	m, a, verify := sealedSnapshotFixture(t)
	for name, change := range map[string]func(*SnapshotManifest){
		"other snapshot": func(s *SnapshotManifest) {
			s.SnapshotID = "other"
		},
		"format": func(s *SnapshotManifest) {
			s.FormatVersion++
		},
		"shape": func(s *SnapshotManifest) {
			s.Shape.MemoryMiB++
		},
		"arch": func(s *SnapshotManifest) {
			s.Arch += "-other"
		},
		"image": func(s *SnapshotManifest) {
			s.ImageDigest = "sha256:" + strings.Repeat("b", 64)
		},
		"fingerprint": func(s *SnapshotManifest) {
			s.CompatFingerprint += "-other"
		},
		"size": func(s *SnapshotManifest) {
			s.WritableDisk.SizeBytes++
		},
		"substituted config": func(s *SnapshotManifest) {
			s.Config = s.DeviceState
		},
		"missing memory": func(s *SnapshotManifest) {
			s.Memory = SnapshotFileDigest{}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := a.Manifest
			change(&s)
			data, err := json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			rewriteSnapshotFile(t, filepath.Join(m.layout.DataDir, a.Meta.ManifestPath), data)
			requireSnapshotMismatch(t, m, verify)
		})
	}
}

func TestSnapshotFailureLeavesNoPublication(t *testing.T) {
	for _, scenario := range []string{"missing disk", "linked config", "wrong disk root", "foreign stage"} {
		t.Run(scenario, func(t *testing.T) {
			m, req, _ := snapshotFixture(t)
			config := filepath.Join(req.StagingDir, req.ConfigFile)
			switch scenario {
			case "missing disk":
				if err := os.Remove(req.SourceWritablePath); err != nil {
					t.Fatal(err)
				}
			case "linked config":
				if err := os.Remove(config); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(req.SourceWritablePath, config); err != nil {
					t.Fatal(err)
				}
			case "wrong disk root":
				req.SourceWritablePath = config
			case "foreign stage":
				foreign := filepath.Join(m.layout.InstancesDir(), "capture")
				if err := os.CopyFS(foreign, os.DirFS(req.StagingDir)); err != nil {
					t.Fatal(err)
				}
				req.StagingDir = foreign
			}
			if _, err := m.SealSnapshot(t.Context(), req); err == nil {
				t.Fatal("sealed invalid snapshot")
			}
			entries, err := os.ReadDir(m.layout.SnapshotsDir())
			if err != nil || len(entries) != 0 {
				t.Fatalf("unexpected publication residue: %v, %v", entries, err)
			}
		})
	}
}
