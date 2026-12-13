package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/pflag"

	"github.com/woxQAQ/silo/internal/config"
)

func TestLoadWithOptionsFiltersSharedSchemaAndRejectsUnknownOrNull(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "shared.yaml")
	if err := os.WriteFile(cfgPath, []byte("state-dir: /file/state\nlisten: 127.0.0.1:9999\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	schema := pflag.NewFlagSet("schema", pflag.ContinueOnError)
	schema.String("config", "", "")
	schema.String("state-dir", "/default", "")
	schema.String("listen", "127.0.0.1:7777", "")

	subFlags := pflag.NewFlagSet("doctor", pflag.ContinueOnError)
	subFlags.String("config", "", "")
	subFlags.String("state-dir", "/default", "")
	if err := subFlags.Parse([]string{"--config", cfgPath}); err != nil {
		t.Fatal(err)
	}

	var out struct {
		Config   string `mapstructure:"config"`
		StateDir string `mapstructure:"state-dir"`
	}
	if err := config.LoadWithOptions(subFlags, "TEST_SUB", &out, config.Options{
		AllowedKeys: schema,
	}); err != nil {
		t.Fatalf("LoadWithOptions with shared schema: %v", err)
	}
	if out.StateDir != "/file/state" {
		t.Fatalf("StateDir = %q, want /file/state", out.StateDir)
	}

	// Unknown key outside schema is still rejected.
	badPath := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(badPath, []byte("state-dir: /file/state\ntypo-key: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := subFlags.Set("config", badPath); err != nil {
		t.Fatal(err)
	}
	if err := config.LoadWithOptions(subFlags, "TEST_SUB", &out, config.Options{
		AllowedKeys: schema,
	}); err == nil || !strings.Contains(err.Error(), "unknown key") {
		t.Fatalf("expected unknown key error, got %v", err)
	}

	// Null value on a schema-only key is still rejected.
	nullPath := filepath.Join(dir, "null.yaml")
	if err := os.WriteFile(nullPath, []byte("listen: null\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := subFlags.Set("config", nullPath); err != nil {
		t.Fatal(err)
	}
	if err := config.LoadWithOptions(subFlags, "TEST_SUB", &out, config.Options{
		AllowedKeys: schema,
	}); err == nil || !strings.Contains(err.Error(), "must not be null") {
		t.Fatalf("expected null error, got %v", err)
	}
}
