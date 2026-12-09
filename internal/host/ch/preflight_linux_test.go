package ch

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/fsutil"
)

func TestPreflightReportsItemizedCgroupAndHypervisorFailures(t *testing.T) {
	dir := t.TempDir()
	cgRoot := filepath.Join(dir, "cgroup")
	if err := os.Mkdir(cgRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgRoot, "cgroup.subtree_control"), []byte("cpu memory io pids\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	fakeCH := filepath.Join(dir, "cloud-hypervisor")
	if err := os.WriteFile(fakeCH, []byte("not-an-elf"), 0o755); err != nil {
		t.Fatal(err)
	}
	digest, err := fsutil.DigestFile(fakeCH)
	if err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(dir, "cloud-hypervisor.json")
	if err := fsutil.WriteJSON(receiptPath, buildReceipt{
		Version:  CloudHypervisorVersion,
		Commit:   CloudHypervisorCommit,
		SHA256:   digest,
		Features: cloudBuildFeatures,
	}); err != nil {
		t.Fatal(err)
	}

	backend := NewCloudHypervisor(CloudHypervisorOptions{
		Binary:       fakeCH,
		BuildReceipt: receiptPath,
		CgroupRoot:   cgRoot,
		IOMax:        "8:0 rbps=104857600 wbps=104857600",
	})
	checks := backend.Preflight(context.Background())
	byName := make(map[string]PreflightCheck, len(checks))
	for _, c := range checks {
		byName[c.Name] = c
	}

	if !byName["cgroup"].OK {
		t.Fatalf("expected cgroup check to pass with all 4 controllers and io.max, got %+v", byName["cgroup"])
	}
	if byName["hypervisor"].OK {
		t.Fatalf("expected non-ELF cloud-hypervisor binary to fail hypervisor check: %+v", byName["hypervisor"])
	}

	// Missing io controller or missing io.max must fail cgroup check cleanly.
	if err := os.WriteFile(filepath.Join(cgRoot, "cgroup.subtree_control"), []byte("cpu memory pids\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.checkCgroup(); err == nil || !strings.Contains(err.Error(), "controller io") {
		t.Fatalf("expected missing io controller error, got %v", err)
	}

	// cpuset must not satisfy the required cpu controller via substring match.
	if err := os.WriteFile(filepath.Join(cgRoot, "cgroup.subtree_control"), []byte("cpuset memory io pids\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.checkCgroup(); err == nil || !strings.Contains(err.Error(), "controller cpu") {
		t.Fatalf("expected missing cpu controller error when only cpuset is enabled, got %v", err)
	}

	// Mismatched receipt release version must fail hypervisor check.
	if err := fsutil.WriteJSON(receiptPath, buildReceipt{
		Version:  "v0.0.0",
		Commit:   CloudHypervisorCommit,
		SHA256:   digest,
		Features: cloudBuildFeatures,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.checkHypervisor(); err == nil || !strings.Contains(err.Error(), "release version") {
		t.Fatalf("expected mismatched release version error, got %v", err)
	}
}

func TestPinnedCloudHypervisorMetadataMatchesDeployHost(t *testing.T) {
	deployDir := filepath.Join("..", "..", "..", "deploy", "host")
	versionBytes, err := os.ReadFile(filepath.Join(deployDir, "cloud-hypervisor-version"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(versionBytes)); got != CloudHypervisorVersion {
		t.Fatalf("deploy/host/cloud-hypervisor-version=%q, want %q", got, CloudHypervisorVersion)
	}
	revisionBytes, err := os.ReadFile(filepath.Join(deployDir, "cloud-hypervisor-revision"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(revisionBytes)); got != CloudHypervisorCommit {
		t.Fatalf("deploy/host/cloud-hypervisor-revision=%q, want %q", got, CloudHypervisorCommit)
	}
}
