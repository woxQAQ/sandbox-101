//go:build linux

package ch

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

func TestInspectUncertainAndPermanentProcessOutcomes(t *testing.T) {
	t.Parallel()
	cgroupRoot := t.TempDir()
	runDir := t.TempDir()
	backend := NewCloudHypervisor(CloudHypervisorOptions{
		Binary:     "/bin/true",
		CgroupRoot: cgroupRoot,
	})
	resource := hosttypes.Resource{
		VMID:     "vm-1",
		Instance: "run-a",
		RunDir:   runDir,
	}

	// Unrecorded live sibling cgroup scope must report StatusUncertain so callers preserve state.
	sibling := filepath.Join(cgroupRoot, "vm-1-run-other")
	if err := os.Mkdir(sibling, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sibling, "cgroup.procs"), []byte("12345\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.Inspect(context.Background(), resource); !errs.IsUncertain(err) {
		t.Fatalf("Inspect with live sibling scope = %v (status %v), want StatusUncertain", err, errs.StatusOf(err))
	}

	// Missing identity receipt with live procs in own scope must also report StatusUncertain.
	ownScope := backend.scope(resource)
	if err := os.Mkdir(ownScope, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ownScope, "cgroup.procs"), []byte("12345\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := backend.process(resource); !errs.IsUncertain(err) {
		t.Fatalf("process without receipt but live cgroup procs = %v (status %v), want StatusUncertain", err, errs.StatusOf(err))
	}

	// Foreign instance receipt is a definite identity mismatch (StatusPermanent).
	if err := fsutil.WriteJSON(filepath.Join(runDir, "process.json"), processReceipt{
		Instance: "run-foreign",
		PID:      99999,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := backend.process(resource); err == nil || errs.StatusOf(err) != errs.StatusPermanent {
		t.Fatalf("process with foreign instance receipt = %v (status %v), want StatusPermanent", err, errs.StatusOf(err))
	}
}
