package main

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/haven/internal/errs"
)

func TestRunPassesWarmTargetsToApplication(t *testing.T) {
	logger, mode := slog.Default(), gin.Mode()
	t.Cleanup(func() {
		slog.SetDefault(logger)
		gin.SetMode(mode)
	})
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	// Application.Open checks the pool policy before opening the state directory.
	// Dropping the targets or the ceiling would reach the uninitialized store.
	t.Setenv("HAVEN_CONFIG", "")
	t.Setenv("HAVEN_WARM_TARGETS", "a/golden=1,a/golden=1")
	args := []string{
		"--mode=serve",
		"--init=false",
		"--state-dir",
		filepath.Join(dir, "new"),
		"--root-token-file",
		token,
		"--max-warm=2",
	}
	if err := run(args); !errors.Is(err, errs.ErrInvalid) || !strings.Contains(err.Error(), "duplicate warm target for a/golden") {
		t.Fatalf("serve with duplicate targets: %v", err)
	}
	if err := run(append(args, "--warm-target=b/golden=3")); !errors.Is(err, errs.ErrInvalid) || !strings.Contains(err.Error(), "warm target for b/golden must be 1..2") {
		t.Fatalf("serve with target above the configured ceiling: %v", err)
	}
	if err := os.Unsetenv("HAVEN_WARM_TARGETS"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "haven.yaml")
	if err := os.WriteFile(path, []byte("warm-targets: [{tenant: a, target: 1}]"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(append(args, "--config", path)); !errors.Is(err, errs.ErrInvalid) || !strings.Contains(err.Error(), "warm target requires tenant and snapshot") {
		t.Fatalf("serve with missing snapshot in file: %v", err)
	}
	// Only the third entry repeats a tuple, even though joining the first two
	// pairs with NUL would give the same string.
	const collisions = `warm-targets:
  - {tenant: "a\0b", snapshot: c, target: 1}
  - {tenant: a, snapshot: "b\0c", target: 1}
  - {tenant: "a\0b", snapshot: c, target: 2}
`
	if err := os.WriteFile(path, []byte(collisions), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(append(args, "--config", path)); !errors.Is(err, errs.ErrInvalid) || !strings.Contains(err.Error(), "duplicate warm target for a\x00b/c") {
		t.Fatalf("serve should reject the repeated (a\\0b, c) target: %v", err)
	}
}
