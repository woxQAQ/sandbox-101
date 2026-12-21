package main

import (
	"encoding/json"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/core"
	"github.com/woxQAQ/silo/internal/storage"
)

// Exercise the same strict decoder for the shipped example and any rendered
// host configuration supplied by the packaging checks.
func TestDeploymentConfig(t *testing.T) {
	for _, path := range []string{"../../deploy/host/silo.example.json", os.Getenv("SILO_TEST_CONFIG")} {
		if path == "" {
			continue
		}
		cfg, err := LoadConfig([]string{"serve", "--config", path})
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if cfg.Registry.MaxConcurrentPullsPerNamespace < 1 || cfg.Registry.StallWindow <= 0 {
			t.Fatal("deployment must retain bounded admin pulls")
		}
		if cfg.VMMUID == cfg.UnpackUID || cfg.VMMGID == cfg.EgressGID || cfg.VMMGID == cfg.UnpackGID || cfg.UnpackGID == cfg.EgressGID {
			t.Fatalf("%s: worker, VMM and proxy must have separate privileges", path)
		}
	}
}

func TestRegistryPolicyLoading(t *testing.T) {
	base, err := os.ReadFile("../../deploy/host/silo.example.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(base, &doc); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "host.json")
	load := func(policy string) (DaemonConfig, error) {
		t.Helper()
		doc["registry"] = json.RawMessage(policy)
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return LoadConfig([]string{"serve", "--config", path})
	}
	cfg, err := load(`{}`)
	if err != nil || cfg.Registry.AllowCreatePull {
		t.Fatalf("implicit pulls must be opt-in: %v", err)
	}
	cfg, err = load(`{
		"allow_create_pull":true, "max_concurrent_pulls":1,
		"allowed_registries":["docker.io/library", "build.example:5000/team"],
		"allowed_private_registries":["build.example:5000"],
		"allowed_private_cidrs":["10.0.0.0/8", "fd00::/8"],
		"auth_file":"/run/secrets/auth.json"
	}`)
	if err != nil {
		t.Fatal(err)
	}
	r := cfg.Registry
	if !r.AllowCreatePull || r.MaxConcurrentPullsPerNamespace != 1 || min(r.PullTimeout, r.StallWindow) <= 0 || r.StallMinBytes == 0 {
		t.Fatal("partial policy lost its limits or left pulls unbounded")
	}
	for _, policy := range []string{
		`{"allowed_registries":["https://reg.example"]}`,
		`{"allowed_registries":["reg.example/team/../other"]}`,
		`{"allowed_registries":["reg.example/team:tag"]}`,
		`{"allowed_private_registries":["*.example"]}`,
		`{"allow_insecure_http_registries":["host:5000/team"]}`,
		`{"allowed_private_cidrs":["10.1.2.3/8"]}`,
		`{"allowed_private_cidrs":["0.0.0.0/0"]}`,
		`{"auth_file":"relative"}`,
		`{"auth_file":"/srv/../secret"}`,
		`{"max_concurrent_pulls":1,"max_concurrent_pulls_per_namespace":2}`,
		`{"max_concurrent_pulls":-1}`,
		`{"stall_window":-1}`,
		`{"pull_timeout":-1}`,
		`{"allowed_registry":["host"]}`,
	} {
		if _, err := load(policy); err == nil {
			t.Errorf("accepted invalid registry policy %s", policy)
		}
	}
}

func TestRegistryWiringAndAuthFileIsolation(t *testing.T) {
	dir := t.TempDir()
	priv := filepath.Join(dir, "auth.json")
	if err := os.WriteFile(priv, []byte(`{"auths":{}}`), 0o400); err != nil {
		t.Fatal(err)
	}
	cfg := DaemonConfig{
		StorePath: filepath.Join(dir, "node.db"),
		RunDir:    "/run-silo-test",
		Registry: RegistryConfig{
			RegistryConfig: storage.RegistryConfig{
				AllowedRegistries:        []string{"docker.io/library"},
				AllowedPrivateRegistries: []string{"127.0.0.1:5000"},
				AllowedPrivateCIDRs:      []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")},
				AuthFile:                 priv,
			},
			PullConfig: core.PullConfig{
				AllowCreatePull: true,
			},
		},
	}
	resolved, err := cfg.Registry.resolve()
	if err != nil {
		t.Fatalf("Registry.resolve: %v", err)
	}
	reg := resolved.RegistryConfig
	if reg.AuthFile != priv || len(reg.AllowedPrivateCIDRs) != 1 || reg.AllowedPrivateCIDRs[0].String() != "127.0.0.1/32" {
		t.Fatalf("unexpected storage registry config: %+v", reg)
	}
	for _, mode := range []os.FileMode{0o400, 0o600, 0o500, 0o700, 0o640, 0o604, 0o200} {
		if err := os.Chmod(priv, mode); err != nil {
			t.Fatal(err)
		}
		err := cfg.preparePaths()
		if (err == nil) != (mode == 0o400 || mode == 0o600) {
			t.Fatalf("auth_file mode %o: %v", mode, err)
		}
	}
	if err := os.Chmod(priv, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink(priv, link); err != nil {
		t.Fatal(err)
	}
	cfg.Registry.AuthFile = link
	if err := cfg.preparePaths(); err == nil {
		t.Fatal("accepted symlinked auth_file")
	}
	cfg.Registry.AuthFile = dir
	if err := cfg.preparePaths(); err == nil {
		t.Fatal("accepted directory as auth_file")
	}
}
