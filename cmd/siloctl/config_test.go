package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSiloctlConfigBindsFlagsEnvAndFiles(t *testing.T) {
	dir := t.TempDir()
	businessFile := filepath.Join(dir, "siloctl.yaml")
	if err := os.WriteFile(businessFile, []byte("endpoint: http://file.example:7777\ntenant: file-tenant\nkey: file-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SILOCTL_ENDPOINT", "http://env.example:7777")
	t.Setenv("SILOCTL_TOKEN_FILE", "/tmp/env-token")
	cfg, rest, err := parseConfig([]string{
		"--config",
		businessFile,
		"--key",
		"flag-key",
		"--request-file",
		"/tmp/request.json",
		"claim",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Config != businessFile || cfg.Endpoint != "http://env.example:7777" || cfg.TokenFile != "/tmp/env-token" ||
		cfg.Tenant != "file-tenant" || cfg.Key != "flag-key" || cfg.RequestFile != "/tmp/request.json" {
		t.Fatalf("unexpected business settings: %+v", cfg)
	}
	if len(rest) != 1 || rest[0] != "claim" {
		t.Fatalf("unexpected positional args: %v", rest)
	}

	adminFile := filepath.Join(dir, "admin.yaml")
	if err := os.WriteFile(adminFile, []byte("socket: /tmp/file.sock\ngc-batch: 32\ngc-budget: 5s\ndry-run: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SILOCTL_ADMIN_SOCKET", "/tmp/env.sock")
	adminCfg, adminRest, err := parseAdminConfig([]string{
		"--config",
		adminFile,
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
		"import",
	})
	if err != nil {
		t.Fatal(err)
	}
	if adminCfg.Config != adminFile || adminCfg.Socket != "/tmp/env.sock" ||
		adminCfg.OCILayout != "/tmp/oci" || adminCfg.Digest != "sha256:fixture" || adminCfg.Materialization != "layered-erofs-v1" ||
		adminCfg.MaxBytes != 1024 || adminCfg.MaxFiles != 64 || !adminCfg.DryRun ||
		adminCfg.GCBatch != 32 || adminCfg.GCBudget != 5*time.Second {
		t.Fatalf("unexpected admin settings: %+v", adminCfg)
	}
	if len(adminRest) != 1 || adminRest[0] != "import" {
		t.Fatalf("unexpected admin positional args: %v", adminRest)
	}

	qCfg, qRest, err := parseAdminConfig([]string{"--kind", "vm", "--id", "vm-123", "--force", "quarantine", "purge"})
	if err != nil {
		t.Fatal(err)
	}
	if qCfg.Kind != "vm" || qCfg.ID != "vm-123" || !qCfg.Force {
		t.Fatalf("unexpected quarantine admin settings: %+v", qCfg)
	}
	if len(qRest) != 2 || qRest[0] != "quarantine" || qRest[1] != "purge" {
		t.Fatalf("unexpected quarantine positional args: %v", qRest)
	}
}
