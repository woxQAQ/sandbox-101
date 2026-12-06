//go:build linux

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/host/ch"
)

func TestRunDoctorChecksStorageAndState(t *testing.T) {
	ctx := context.Background()
	// Use /dev/shm (tmpfs) when available so stat and /proc/self/maps agree on
	// device identity even when /tmp resides on a Btrfs subvolume or overlayfs.
	baseDir := t.TempDir()
	if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
		shmDir, err := os.MkdirTemp("/dev/shm", "silo-doctor-test-*")
		if err == nil {
			t.Cleanup(func() {
				_ = os.RemoveAll(shmDir)
			})
			baseDir = shmDir
		}
	}
	stateDir := filepath.Join(baseDir, "silo-state")

	cfg, err := parseConfig([]string{
		"--mode",
		"doctor",
		"--state-dir",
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
	if !byName["state"].OK {
		t.Fatalf("expected uninitialized state check to pass, got %+v", byName["state"])
	}
	if byName["hypervisor"].OK || byName["cgroup"].OK {
		t.Fatalf("expected missing hypervisor and cgroup checks to fail, got hypervisor=%+v cgroup=%+v", byName["hypervisor"], byName["cgroup"])
	}

	// Initialize a real store and verify doctor validates both 0700 storage and SQLite state.
	st, err := application.OpenStore(stateDir, true)
	if err != nil {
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

	// Overly permissive state directory must fail the storage check.
	if err := os.Chmod(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	badPerms := indexDoctorChecks(t, runDoctor(ctx, cfg).Checks)
	if badPerms["storage"].OK {
		t.Fatalf("expected mode 0755 state directory to fail storage check: %+v", badPerms["storage"])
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
