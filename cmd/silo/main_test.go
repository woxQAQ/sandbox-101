package main

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/silo/internal/application"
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
	// Application.Open validates pool policy before opening the uninitialized
	// state directory (which would fail with store.ErrRecovery instead of ErrInvalid).
	t.Setenv("SILO_CONFIG", "")
	t.Setenv("SILO_WARM_TARGETS", "a/golden=1,a/golden=1")
	args := []string{
		"--mode=serve",
		"--init=false",
		"--state-dir",
		filepath.Join(dir, "new"),
		"--root-token-file",
		token,
		"--max-warm=2",
	}
	if err := run(args); !errors.Is(err, application.ErrInvalid) {
		t.Fatalf("serve with duplicate targets returned %v, want application.ErrInvalid", err)
	}
	if err := run(append(args, "--warm-target=b/golden=3")); !errors.Is(err, application.ErrInvalid) {
		t.Fatalf("serve with target above configured ceiling returned %v, want application.ErrInvalid", err)
	}
	if err := os.Unsetenv("SILO_WARM_TARGETS"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "silo.yaml")
	if err := os.WriteFile(path, []byte("warm-targets: [{tenant: a, target: 1}]"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(append(args, "--config", path)); !errors.Is(err, application.ErrInvalid) {
		t.Fatalf("serve with missing snapshot in file returned %v, want application.ErrInvalid", err)
	}
}
