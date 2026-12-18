package main

import (
	"os"
	"testing"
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
		if cfg.VMMUID == cfg.UnpackUID || cfg.VMMGID == cfg.EgressGID || cfg.VMMGID == cfg.UnpackGID || cfg.UnpackGID == cfg.EgressGID {
			t.Fatalf("%s: worker, VMM and proxy must have separate privileges", path)
		}
	}
}
