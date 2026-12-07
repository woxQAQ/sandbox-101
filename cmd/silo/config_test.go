package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/sandbox"
)

func TestDaemonWarmTargetSources(t *testing.T) {
	t.Setenv("SILO_CONFIG", "")
	t.Setenv("SILO_WARM_TARGETS", "")
	if err := os.Unsetenv("SILO_WARM_TARGETS"); err != nil {
		t.Fatal(err)
	}
	fileTargets := []sandbox.WarmTarget{
		{
			TenantID:   "a",
			SnapshotID: "golden",
			Target:     1,
		},
		{
			TenantID:   "b",
			SnapshotID: "golden",
			Target:     2,
		},
	}
	for _, tc := range []struct {
		name string
		body string
	}{
		{"silo.yaml", "warm-targets:\n  - {tenant: a, snapshot: golden, target: 1}\n  - {tenant: b, snapshot: golden, target: 2}\n"},
		{"silo.json", `{"warm-targets":[{"tenant":"a","snapshot":"golden","target":1},{"tenant":"b","snapshot":"golden","target":2}]}`},
		{"silo.toml", "[[warm-targets]]\ntenant='a'\nsnapshot='golden'\ntarget=1\n[[warm-targets]]\ntenant='b'\nsnapshot='golden'\ntarget=2\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tc.name)
			if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			checkDaemonTargets(t, []string{"--config", path}, fileTargets)
		})
	}
	checkDaemonTargets(t, nil, nil)
	path := filepath.Join(t.TempDir(), "silo.yaml")
	if err := os.WriteFile(path, []byte("warm-targets: [{tenant: file, snapshot: golden, target: 1}]"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SILO_CONFIG", path)
	t.Setenv("SILO_WARM_TARGETS", "env/first=3,env/second=2")
	checkDaemonTargets(t, nil, []sandbox.WarmTarget{
		{
			TenantID:   "env",
			SnapshotID: "first",
			Target:     3,
		},
		{
			TenantID:   "env",
			SnapshotID: "second",
			Target:     2,
		},
	})
	checkDaemonTargets(t, []string{"--warm-target", "cli/first=2", "--warm-target=cli/second=1"}, []sandbox.WarmTarget{
		{
			TenantID:   "cli",
			SnapshotID: "first",
			Target:     2,
		},
		{
			TenantID:   "cli",
			SnapshotID: "second",
			Target:     1,
		},
	})
	checkDaemonTargets(t, []string{"--warm-target="}, nil)
	checkDaemonTargets(t, []string{"--warm-target=cli/old=3", "--warm-target="}, nil)
	checkDaemonTargets(t, []string{
		"--warm-target=cli/old=3",
		"--warm-target=",
		"--warm-target=cli/first=2",
		"--warm-target=cli/second=1",
	}, []sandbox.WarmTarget{
		{
			TenantID:   "cli",
			SnapshotID: "first",
			Target:     2,
		},
		{
			TenantID:   "cli",
			SnapshotID: "second",
			Target:     1,
		},
	})
	t.Setenv("SILO_WARM_TARGETS", "")
	checkDaemonTargets(t, nil, nil)
}

func TestDaemonRejectsMalformedWarmTargets(t *testing.T) {
	t.Setenv("SILO_CONFIG", "")
	t.Setenv("SILO_WARM_TARGETS", "bad")
	if _, err := parseConfig(nil); err == nil {
		t.Fatal("accepted malformed warm target from environment")
	}
	if err := os.Unsetenv("SILO_WARM_TARGETS"); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"missing-count", "a/=1", "/s=1", "a/s/extra=2", "a/s=0", "a/s=1.5"} {
		if _, err := parseConfig([]string{"--warm-target", value}); err == nil {
			t.Errorf("accepted --warm-target %q", value)
		}
	}
	for _, body := range []string{
		"warm-target: []",
		"warm-targets: null",
		"warm-targets: [{tenant: a, snapshot: s, target: 1.5}]",
		"warm-targets: [{tenant: a, snapshot: s, target: 1, extra: field}]",
	} {
		path := filepath.Join(t.TempDir(), "silo.yaml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := parseConfig([]string{"--config", path}); err == nil {
			t.Errorf("accepted file containing %q", body)
		}
	}
}

func TestDaemonAuditMaxBytesSources(t *testing.T) {
	t.Setenv("SILO_CONFIG", "")
	t.Setenv("SILO_AUDIT_MAX_BYTES", "")
	if err := os.Unsetenv("SILO_AUDIT_MAX_BYTES"); err != nil {
		t.Fatal(err)
	}
	cfg, err := parseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AuditMaxBytes != 0 {
		t.Errorf("default audit-max-bytes = %d, want 0 (application default)", cfg.AuditMaxBytes)
	}
	t.Setenv("SILO_AUDIT_MAX_BYTES", "33554432")
	cfg, err = parseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AuditMaxBytes != 33554432 {
		t.Errorf("env audit-max-bytes = %d, want 33554432", cfg.AuditMaxBytes)
	}
	if err := os.Unsetenv("SILO_AUDIT_MAX_BYTES"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "silo.yaml")
	if err := os.WriteFile(path, []byte("audit-max-bytes: 4194304"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = parseConfig([]string{"--config", path})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AuditMaxBytes != 4194304 {
		t.Errorf("file audit-max-bytes = %d, want 4194304", cfg.AuditMaxBytes)
	}
	cfg, err = parseConfig([]string{"--config", path, "--audit-max-bytes", "8388608"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AuditMaxBytes != 8388608 {
		t.Errorf("flag audit-max-bytes = %d, want 8388608", cfg.AuditMaxBytes)
	}
	if _, err = parseConfig([]string{"--audit-max-bytes", "-1"}); err == nil {
		t.Error("accepted negative audit-max-bytes")
	}
}

func TestDaemonAuditRetentionSources(t *testing.T) {
	t.Setenv("SILO_CONFIG", "")
	for _, key := range []string{"SILO_AUDIT_MAX_ARCHIVES", "SILO_AUDIT_MAX_AGE"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := parseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AuditMaxArchives != 0 || cfg.AuditMaxAge != 0 {
		t.Fatalf("default audit retention = (%d, %v), want (0, 0)", cfg.AuditMaxArchives, cfg.AuditMaxAge)
	}

	t.Setenv("SILO_AUDIT_MAX_ARCHIVES", "32")
	t.Setenv("SILO_AUDIT_MAX_AGE", "168h")
	cfg, err = parseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AuditMaxArchives != 32 || cfg.AuditMaxAge != 168*time.Hour {
		t.Fatalf("env audit retention = (%d, %v), want (32, 168h)", cfg.AuditMaxArchives, cfg.AuditMaxAge)
	}
	for _, key := range []string{"SILO_AUDIT_MAX_ARCHIVES", "SILO_AUDIT_MAX_AGE"} {
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}

	path := filepath.Join(t.TempDir(), "silo.yaml")
	if err := os.WriteFile(path, []byte("audit-max-archives: 8\naudit-max-age: 24h\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = parseConfig([]string{"--config", path})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AuditMaxArchives != 8 || cfg.AuditMaxAge != 24*time.Hour {
		t.Fatalf("file audit retention = (%d, %v), want (8, 24h)", cfg.AuditMaxArchives, cfg.AuditMaxAge)
	}

	cfg, err = parseConfig([]string{"--config", path, "--audit-max-archives", "4", "--audit-max-age", "12h"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AuditMaxArchives != 4 || cfg.AuditMaxAge != 12*time.Hour {
		t.Fatalf("flag audit retention = (%d, %v), want (4, 12h)", cfg.AuditMaxArchives, cfg.AuditMaxAge)
	}

	if _, err = parseConfig([]string{"--audit-max-archives", "-1"}); err == nil {
		t.Error("accepted negative audit-max-archives")
	}
	if _, err = parseConfig([]string{"--audit-max-age", "-1s"}); err == nil {
		t.Error("accepted negative audit-max-age")
	}
}

func TestDaemonEgressPKIAndModes(t *testing.T) {
	t.Setenv("SILO_CONFIG", "")
	for _, partial := range [][]string{
		{"--egress-root-ca", "/tmp/root.crt"},
		{"--egress-root-ca", "/tmp/root.crt", "--egress-intermediate-cert", "/tmp/inter.crt"},
		{"--egress-intermediate-key", "/tmp/inter.key"},
	} {
		if _, err := parseConfig(partial); err == nil {
			t.Errorf("accepted partial egress PKI flags: %v", partial)
		}
	}
	cfg, err := parseConfig([]string{
		"--egress-root-ca",
		"/tmp/root.crt",
		"--egress-intermediate-cert",
		"/tmp/inter.crt",
		"--egress-intermediate-key",
		"/tmp/inter.key",
		"--mode",
		"export-egress-ca",
	})
	if err != nil {
		t.Fatalf("parseConfig valid egress PKI: %v", err)
	}
	if cfg.EgressRootCA != "/tmp/root.crt" || cfg.EgressIntermediateCert != "/tmp/inter.crt" || cfg.EgressIntermediateKey != "/tmp/inter.key" || cfg.Mode != "export-egress-ca" {
		t.Fatalf("unexpected parsed egress PKI config: %+v", cfg)
	}
	if _, err := parseConfig([]string{"--mode", "rotate-egress-ca"}); err != nil {
		t.Fatalf("parseConfig rotate-egress-ca: %v", err)
	}
	if _, err := parseConfig([]string{"--mode", "rotate-preview-key"}); err != nil {
		t.Fatalf("parseConfig rotate-preview-key: %v", err)
	}
}

func checkDaemonTargets(t *testing.T, args []string, want []sandbox.WarmTarget) {
	t.Helper()
	cfg, err := parseConfig(args)
	if err != nil {
		t.Fatalf("parseConfig(%q): %v", args, err)
	}
	if !slices.Equal(cfg.WarmTargets, want) {
		t.Errorf("parseConfig(%q) targets = %+v, want %+v", args, cfg.WarmTargets, want)
	}
}
