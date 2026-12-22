package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func snapshotFixture(t *testing.T) (*HostManager, SnapshotStage, SealSnapshotRequest, VerifySnapshotRequest) {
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
	stage, req := stageSnapshotInputs(t, m)
	t.Cleanup(func() {
		if err := stage.Close(); err != nil {
			t.Error(err)
		}
		if err := removeTree(filepath.Join(m.layout.SnapshotsDir(), req.SnapshotID)); err != nil {
			t.Error(err)
		}
	})
	return m, stage, req, VerifySnapshotRequest{
		SnapshotID:                req.SnapshotID,
		ExpectedImageDigest:       req.ImageDigest,
		ExpectedShape:             req.Shape,
		ExpectedArch:              cfg.HostArch,
		ExpectedCompatFingerprint: cfg.CompatFingerprint,
	}
}

func stageSnapshotInputs(t *testing.T, m *HostManager) (SnapshotStage, SealSnapshotRequest) {
	t.Helper()
	disk, err := m.layout.InstanceWritablePath("parent")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(disk), 0o700); err != nil {
		t.Fatal(err)
	}
	stage, err := m.BeginSnapshot(t.Context(), "parent")
	if err != nil {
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
		ConfigFile:            "config.json",
		StateFile:             "state.json",
		MemoryFile:            "memory-ranges",
		HostCompatFingerprint: m.cfg.CompatFingerprint,
	}
	for _, path := range []string{
		disk,
		filepath.Join(stage.Dir(), req.ConfigFile),
		filepath.Join(stage.Dir(), req.StateFile),
		filepath.Join(stage.Dir(), req.MemoryFile),
	} {
		if err := os.WriteFile(path, []byte(filepath.Base(path)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return stage, req
}

func sealedSnapshotFixture(t *testing.T) (*HostManager, SnapshotArtifact, VerifySnapshotRequest) {
	t.Helper()
	m, stage, req, verify := snapshotFixture(t)
	a, err := stage.Seal(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	return m, a, verify
}

func TestSnapshotRecoverySweepsOnlyUnpublishedCopies(t *testing.T) {
	m, stage, req, verify := snapshotFixture(t)
	a, err := stage.Seal(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	// Recreate the last durable state before the publishing rename.
	orphan := filepath.Join(m.layout.SnapshotsDir(), ".snapshot-interrupted")
	if err := os.Rename(filepath.Join(m.layout.DataDir, a.Meta.Dir), orphan); err != nil {
		t.Fatal(err)
	}
	if _, err := stage.Seal(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := stage.Close(); err != nil {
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
	for _, scenario := range []string{"missing disk", "linked config", "outside config", "closed stage"} {
		t.Run(scenario, func(t *testing.T) {
			m, stage, req, _ := snapshotFixture(t)
			disk, err := m.layout.InstanceWritablePath("parent")
			if err != nil {
				t.Fatal(err)
			}
			config := filepath.Join(stage.Dir(), req.ConfigFile)
			switch scenario {
			case "missing disk":
				if err := os.Remove(disk); err != nil {
					t.Fatal(err)
				}
			case "linked config":
				if err := os.Remove(config); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(disk, config); err != nil {
					t.Fatal(err)
				}
			case "outside config":
				req.ConfigFile = disk
			case "closed stage":
				if err := stage.Close(); err != nil {
					t.Fatal(err)
				}
				if err := stage.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := stage.Seal(t.Context(), req); err == nil {
				t.Fatal("sealed invalid snapshot")
			}
			entries, err := os.ReadDir(m.layout.SnapshotsDir())
			if err != nil || len(entries) != 0 {
				t.Fatalf("unexpected publication residue: %v, %v", entries, err)
			}
		})
	}
}
