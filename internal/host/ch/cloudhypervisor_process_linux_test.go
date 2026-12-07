package ch

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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

func TestProcessPIDReuseChecksOwnCgroupScope(t *testing.T) {
	t.Parallel()
	cgroupRoot := t.TempDir()
	runDir := t.TempDir()
	backend := NewCloudHypervisor(CloudHypervisorOptions{
		Binary:     "/bin/true",
		CgroupRoot: cgroupRoot,
	})
	resource := hosttypes.Resource{
		VMID:     "vm-reused",
		Instance: "run-a",
		RunDir:   runDir,
	}

	// Simulate an exited VMM whose PID was reused by the current test process
	// (guaranteed alive with a different start_time than 1).
	if err := fsutil.WriteJSON(filepath.Join(runDir, "process.json"), processReceipt{
		Instance:  resource.Instance,
		PID:       os.Getpid(),
		StartTime: 1,
		BootID:    bootID(),
	}); err != nil {
		t.Fatal(err)
	}

	// Empty/absent own cgroup proves the original VMM exited cleanly.
	if _, alive, err := backend.process(resource); err != nil || alive {
		t.Fatalf("process with reused PID and absent scope = alive=%v err=%v, want alive=false err=nil", alive, err)
	}
	ownScope := backend.scope(resource)
	if err := os.Mkdir(ownScope, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ownScope, "cgroup.procs"), []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, alive, err := backend.process(resource); err != nil || alive {
		t.Fatalf("process with reused PID and empty scope = alive=%v err=%v, want alive=false err=nil", alive, err)
	}

	// If own cgroup is still populated despite PID reuse, fail closed as StatusUncertain.
	if err := os.WriteFile(filepath.Join(ownScope, "cgroup.procs"), []byte("12345\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := backend.process(resource); !errs.IsUncertain(err) {
		t.Fatalf("process with reused PID and populated scope = %v (status %v), want StatusUncertain", err, errs.StatusOf(err))
	}
}

func TestQuarantineInspectAndPurgeCgroupSafety(t *testing.T) {
	t.Parallel()
	cgroupRoot := t.TempDir()
	vmDir := t.TempDir()
	runDir := filepath.Join(vmDir, "runs", "run-a")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "process.json"), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	backend := NewCloudHypervisor(CloudHypervisorOptions{
		Binary:     "/bin/true",
		CgroupRoot: cgroupRoot,
	})
	resource := hosttypes.Resource{
		VMID:         "vm-q1",
		Instance:     "run-a",
		Dir:          vmDir,
		RunDir:       runDir,
		NetworkToken: "net-q1",
		Slot:         1,
	}

	// Empty scope with corrupt process.json: InspectQuarantine surfaces error and
	// PurgeQuarantine(force=false) safely removes the empty scope.
	ownScope := backend.scope(resource)
	if err := os.Mkdir(ownScope, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ownScope, "cgroup.procs"), []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
	obs := backend.InspectQuarantine(context.Background(), resource)
	if obs.ProcessAlive || obs.InspectError == "" || len(obs.CgroupScopes) != 1 {
		t.Fatalf("InspectQuarantine(empty scope) = %+v", obs)
	}
	// Remove fake cgroup.procs so os.Remove(ownScope) works on plain tmpfs directory.
	if err := os.Remove(filepath.Join(ownScope, "cgroup.procs")); err != nil {
		t.Fatal(err)
	}
	if err := backend.PurgeQuarantine(context.Background(), resource, false); err != nil {
		t.Fatalf("PurgeQuarantine(empty scope, force=false) = %v", err)
	}
	if _, err := os.Stat(ownScope); !os.IsNotExist(err) {
		t.Fatalf("expected empty scope removed, stat err = %v", err)
	}

	// Populated scope with a real subprocess: force=false must refuse with ErrConflict,
	// while force=true kills the process and cleans up once the scope drains.
	if err := os.Mkdir(ownScope, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	procsPath := filepath.Join(ownScope, "cgroup.procs")
	if err := os.WriteFile(procsPath, []byte(strconv.Itoa(cmd.Process.Pid)+"\n"), 0o600); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal(err)
	}

	liveObs := backend.InspectQuarantine(context.Background(), resource)
	if !liveObs.ProcessAlive || len(liveObs.LivePIDs) != 1 || liveObs.LivePIDs[0] != cmd.Process.Pid {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("InspectQuarantine(live scope) = %+v, want pid %d", liveObs, cmd.Process.Pid)
	}
	if err := backend.PurgeQuarantine(context.Background(), resource, false); !errors.Is(err, hosttypes.ErrConflict) {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("PurgeQuarantine(live scope, force=false) = %v, want hosttypes.ErrConflict", err)
	}

	// Simulate kernel cgroupfs behavior: remove cgroup.procs once the killed process exits.
	reaped := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		_ = os.Remove(procsPath)
		reaped <- err
	}()
	if err := backend.PurgeQuarantine(context.Background(), resource, true); err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("PurgeQuarantine(live scope, force=true) = %v", err)
	}
	if waitErr := <-reaped; waitErr == nil {
		t.Fatalf("expected sleep process to be terminated by SIGKILL, exited cleanly")
	}
	if _, err := os.Stat(ownScope); !os.IsNotExist(err) {
		t.Fatalf("expected drained scope removed after force purge, stat err = %v", err)
	}
}
