package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/internal/host/ch"
	"github.com/woxQAQ/silo/internal/store/sqlite"
)

func TestRunDoctorChecksStorageAndState(t *testing.T) {
	ctx := context.Background()
	baseDir := t.TempDir()
	stateDir := filepath.Join(baseDir, "silo-state")

	cfg, err := parseDoctorConfig([]string{
		"--state-dir",
		stateDir,
		"--data-dir",
		stateDir,
		"--cloud-hypervisor",
		filepath.Join(baseDir, "missing-ch"),
		"--cgroup-root",
		filepath.Join(baseDir, "missing-cgroup"),
	})
	if err != nil {
		t.Fatal(err)
	}

	report := runDoctor(ctx, cfg)
	if report.OK {
		t.Fatalf("expected overall failure with missing CH/cgroup, got %+v", report)
	}
	byName := indexDoctorChecks(t, report.Checks)
	for _, name := range []string{
		"hypervisor",
		"devices",
		"cgroup",
		"network",
		"image-tools",
		"storage",
		"state",
	} {
		if _, ok := byName[name]; !ok {
			t.Fatalf("missing doctor check %q in %+v", name, report.Checks)
		}
	}
	if !byName["storage"].OK {
		t.Fatalf("expected COW-compatible storage check to pass in %s, got %+v", baseDir, byName["storage"])
	}
	if !strings.Contains(byName["storage"].Detail, "layout=same-fs") {
		t.Fatalf("expected storage detail to report layout=same-fs, got %q", byName["storage"].Detail)
	}
	probe, err := fsx.ProbeReflink(baseDir, baseDir)
	if err != nil {
		t.Fatalf("ProbeReflink(%s): %v", baseDir, err)
	}
	wantReflink := "reflink=" + string(probe)
	if !strings.Contains(byName["storage"].Detail, wantReflink) {
		t.Fatalf("expected storage detail to contain %q, got %q", wantReflink, byName["storage"].Detail)
	}
	if os.Getenv("SANDBOX_REQUIRE_BTRFS_SUBVOL_TEST") == "1" && !strings.Contains(byName["storage"].Detail, "reflink=supported") {
		t.Fatalf("expected Btrfs subvolume doctor check to report reflink=supported, got %q", byName["storage"].Detail)
	}
	if !byName["state"].OK {
		t.Fatalf("expected uninitialized state check to pass, got %+v", byName["state"])
	}
	if byName["hypervisor"].OK || byName["cgroup"].OK {
		t.Fatalf("expected missing hypervisor and cgroup checks to fail, got hypervisor=%+v cgroup=%+v", byName["hypervisor"], byName["cgroup"])
	}

	// Initialize a real store and verify doctor validates both 0700 storage and SQLite state.
	st, err := sqlite.Open(stateDir, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Database().ExecContext(ctx, `INSERT INTO snapshots
		(id, state, created_at, image_digest, vcpus, memory_mib, disk_mib)
		VALUES ('snap-0123456789abcdef0123456789abcdef', 'ready', CURRENT_TIMESTAMP, 'image', 1, 1, 1)`); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	initialized := indexDoctorChecks(t, runDoctor(ctx, cfg).Checks)
	if !initialized["storage"].OK {
		t.Fatalf("expected initialized 0700 storage check to pass, got %+v", initialized["storage"])
	}
	if !initialized["state"].OK {
		t.Fatalf("expected initialized SQLite state check to pass, got %+v", initialized["state"])
	}
	if detail := initialized["state"].Detail; !strings.Contains(detail, "snapshots_verified=0 snapshots_unreferenced=1") {
		t.Fatalf("expected the unreferenced ready snapshot to be counted separately, got %q", detail)
	}

	// Verify explicit vms/ and snapshots/ directories on the same filesystem pass.
	for _, sub := range []string{"vms", "snapshots"} {
		if err := os.MkdirAll(filepath.Join(stateDir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	withSubdirs := indexDoctorChecks(t, runDoctor(ctx, cfg).Checks)
	if !withSubdirs["storage"].OK {
		t.Fatalf("expected storage check with vms/snapshots subdirs to pass, got %+v", withSubdirs["storage"])
	}

	// A non-directory vms entry must fail storage layout verification.
	if err := os.Remove(filepath.Join(stateDir, "vms")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "vms"), []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	badSubdir := indexDoctorChecks(t, runDoctor(ctx, cfg).Checks)
	if badSubdir["storage"].OK {
		t.Fatalf("expected non-directory vms path to fail storage check: %+v", badSubdir["storage"])
	}
	if err := os.Remove(filepath.Join(stateDir, "vms")); err != nil {
		t.Fatal(err)
	}

	// A symlinked vms subdirectory must also fail storage layout verification.
	otherDir := filepath.Join(baseDir, "external-vms")
	if err := os.MkdirAll(otherDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(otherDir, filepath.Join(stateDir, "vms")); err != nil {
		t.Fatal(err)
	}
	symlinkSubdir := indexDoctorChecks(t, runDoctor(ctx, cfg).Checks)
	if symlinkSubdir["storage"].OK {
		t.Fatalf("expected symlinked vms path to fail storage check: %+v", symlinkSubdir["storage"])
	}
	if err := os.Remove(filepath.Join(stateDir, "vms")); err != nil {
		t.Fatal(err)
	}

	// Overly permissive state directory must fail the storage check.
	if err := os.Chmod(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	badPerms := indexDoctorChecks(t, runDoctor(ctx, cfg).Checks)
	if badPerms["storage"].OK {
		t.Fatalf("expected mode 0755 state directory to fail storage check: %+v", badPerms["storage"])
	}

	// A symlinked state directory pointing at a 0700 target directory (before vms/ or
	// snapshots/ exist) must pass storage verification consistently via os.Stat.
	realStateDir := filepath.Join(baseDir, "real-state")
	if err := os.MkdirAll(realStateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	symlinkStateDir := filepath.Join(baseDir, "symlink-state")
	if err := os.Symlink(realStateDir, symlinkStateDir); err != nil {
		t.Fatal(err)
	}
	if _, err := checkStorage(symlinkStateDir, symlinkStateDir); err != nil {
		t.Fatalf("expected symlinked state directory to pass checkStorage, got: %v", err)
	}

	// When StateDir and DataDir are separated and StateDir is uninitialized,
	// overly permissive StateDir must still fail the storage check even if DataDir is 0700.
	sepStateDir := filepath.Join(baseDir, "sep-state")
	sepDataDir := filepath.Join(baseDir, "sep-data")
	if err := os.MkdirAll(sepStateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(sepStateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(sepDataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sepCfg, err := parseDoctorConfig([]string{
		"--state-dir",
		sepStateDir,
		"--data-dir",
		sepDataDir,
		"--cloud-hypervisor",
		filepath.Join(baseDir, "missing-ch"),
		"--cgroup-root",
		filepath.Join(baseDir, "missing-cgroup"),
	})
	if err != nil {
		t.Fatal(err)
	}
	sepChecks := indexDoctorChecks(t, runDoctor(ctx, sepCfg).Checks)
	if sepChecks["storage"].OK {
		t.Fatalf("expected mode 0755 separate state-dir to fail storage check even when data-dir is 0700: %+v", sepChecks["storage"])
	}
}

func indexDoctorChecks(t *testing.T, checks []ch.PreflightCheck) map[string]ch.PreflightCheck {
	t.Helper()
	out := make(map[string]ch.PreflightCheck, len(checks))
	for _, c := range checks {
		out[c.Name] = c
	}
	return out
}
