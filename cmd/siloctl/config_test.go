package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/cli"
)

func TestSiloctlConfigBindsFlagsEnvAndFiles(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "siloctl.yaml")
	if err := os.WriteFile(cfgFile, []byte("socket: /tmp/file.sock\ngc-batch: 32\ngc-budget: 5s\ndry-run: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SILOCTL_SOCKET", "/tmp/env.sock")

	// image import reads shared siloctl.yaml while decoding only import settings.
	var importCfg imageImportConfig
	root := newRootCommand()
	setLeafRun(t, root, []string{"image", "import"}, func(_ context.Context, cmd *cli.Command, _ []string) error {
		return loadConfig(cmd, &importCfg)
	})
	if err := root.Execute(t.Context(), []string{
		"--config",
		cfgFile,
		"image",
		"import",
		"--oci-layout",
		"/tmp/oci",
		"--digest",
		"sha256:fixture",
		"--materialization",
		"layered-erofs-v1",
		"--max-bytes",
		"1024",
		"--max-files",
		"64",
	}, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	wantImport := imageImportConfig{
		baseConfig: baseConfig{
			Config: cfgFile,
			Socket: "/tmp/env.sock",
		},
		OCILayout:       "/tmp/oci",
		Digest:          "sha256:fixture",
		Materialization: "layered-erofs-v1",
		MaxBytes:        1024,
		MaxFiles:        64,
	}
	if importCfg != wantImport {
		t.Fatalf("import config = %+v, want %+v", importCfg, wantImport)
	}

	// gc decodes gc settings from the same config file.
	var gcCfg gcConfig
	root = newRootCommand()
	setLeafRun(t, root, []string{"gc"}, func(_ context.Context, cmd *cli.Command, _ []string) error {
		return loadConfig(cmd, &gcCfg)
	})
	if err := root.Execute(t.Context(), []string{"gc", "--config", cfgFile}, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	wantGC := gcConfig{
		baseConfig: baseConfig{
			Config: cfgFile,
			Socket: "/tmp/env.sock",
		},
		DryRun:   true,
		GCBatch:  32,
		GCBudget: 5 * time.Second,
	}
	if gcCfg != wantGC {
		t.Fatalf("gc config = %+v, want %+v", gcCfg, wantGC)
	}

	// quarantine purge decodes its local target and --force flags.
	var purgeCfg quarantinePurgeConfig
	root = newRootCommand()
	setLeafRun(t, root, []string{"quarantine", "purge"}, func(_ context.Context, cmd *cli.Command, _ []string) error {
		return loadConfig(cmd, &purgeCfg)
	})
	if err := root.Execute(t.Context(), []string{"quarantine", "purge", "--kind", "vm", "--id", "vm-123", "--force"}, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if purgeCfg.Kind != "vm" || purgeCfg.ID != "vm-123" || !purgeCfg.Force {
		t.Fatalf("unexpected quarantine purge settings: %+v", purgeCfg)
	}
}

func setLeafRun(t *testing.T, root *cli.Command, path []string, fn func(context.Context, *cli.Command, []string) error) {
	t.Helper()
	cur := root
	for _, part := range path {
		var found *cli.Command
		for _, sub := range cur.Commands {
			if sub.Name() == part {
				found = sub
				break
			}
		}
		if found == nil {
			t.Fatalf("command %q not found under %q", part, cur.Name())
		}
		cur = found
	}
	cur.Run = fn
}
