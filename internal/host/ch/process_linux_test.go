package ch

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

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

	currentBootID, err := bootID()
	if err != nil {
		t.Fatal(err)
	}
	// Simulate an exited VMM whose PID was reused by the current test process
	// (guaranteed alive with a different start_time than 1).
	if err := fsutil.WriteJSON(filepath.Join(runDir, "process.json"), processReceipt{
		Instance:  resource.Instance,
		PID:       os.Getpid(),
		StartTime: 1,
		BootID:    currentBootID,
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

	// Populated scope with a real subprocess NOT belonging to ownScope in /proc/<pid>/cgroup:
	// - force=false must refuse with ErrConflict;
	// - force=true without cgroup.kill must fail closed with StatusUncertain rather than
	//   sending SIGKILL to a PID whose /proc/<pid>/cgroup does not match ownScope (PID-reuse guard).
	if err := os.Mkdir(ownScope, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	procsPath := filepath.Join(ownScope, "cgroup.procs")
	if err := os.WriteFile(procsPath, []byte(strconv.Itoa(cmd.Process.Pid)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	liveObs := backend.InspectQuarantine(context.Background(), resource)
	if !liveObs.ProcessAlive || len(liveObs.LivePIDs) != 1 || liveObs.LivePIDs[0] != cmd.Process.Pid {
		t.Fatalf("InspectQuarantine(live scope) = %+v, want pid %d", liveObs, cmd.Process.Pid)
	}
	if err := backend.PurgeQuarantine(context.Background(), resource, false); !errors.Is(err, hosttypes.ErrConflict) {
		t.Fatalf("PurgeQuarantine(live scope, force=false) = %v, want hosttypes.ErrConflict", err)
	}
	if err := backend.PurgeQuarantine(context.Background(), resource, true); !errs.IsUncertain(err) {
		t.Fatalf("PurgeQuarantine(mismatched cgroup pid, force=true) = %v, want StatusUncertain", err)
	}
	// Process must still be alive because killScope refused to signal an out-of-scope PID.
	if err := unix.Kill(cmd.Process.Pid, 0); err != nil {
		t.Fatalf("expected out-of-scope process to remain alive after refused killScope, kill(0) = %v", err)
	}

	// Simulate kernel cgroup.kill: once cgroup.kill is exposed and the scope drains,
	// PurgeQuarantine(force=true) writes "1" and removes the empty scope directory.
	killPath := filepath.Join(ownScope, "cgroup.kill")
	if err := os.WriteFile(killPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	drained := make(chan error, 1)
	go func() {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			body, err := os.ReadFile(killPath)
			if err == nil && string(body) == "1" {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				_ = os.Remove(procsPath)
				_ = os.Remove(killPath)
				drained <- nil
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		drained <- errors.New("timed out waiting for cgroup.kill write")
	}()
	if err := backend.PurgeQuarantine(context.Background(), resource, true); err != nil {
		t.Fatalf("PurgeQuarantine(cgroup.kill, force=true) = %v", err)
	}
	if err := <-drained; err != nil {
		t.Fatalf("cgroup.kill simulation failed: %v", err)
	}
	if _, err := os.Stat(ownScope); !os.IsNotExist(err) {
		t.Fatalf("expected drained scope removed after force purge, stat err = %v", err)
	}
}

func TestProcCgroupMatchesScope(t *testing.T) {
	t.Parallel()
	if !procCgroupMatchesScope("0::/user.slice/silo/vm-1-run-a\n", "vm-1-run-a") {
		t.Fatal("expected exact scope suffix match")
	}
	if procCgroupMatchesScope("0::/user.slice/silo/vm-1-run-ab\n", "vm-1-run-a") {
		t.Fatal("unexpected prefix match on different scope name")
	}
	if procCgroupMatchesScope("0::/user.slice/silo/other\n", "vm-1-run-a") {
		t.Fatal("unexpected match on unrelated scope")
	}
}

func TestKillScopedPIDHandlesProcessExitAfterPidfdOpen(t *testing.T) {
	t.Parallel()
	scopePath := filepath.Join(t.TempDir(), "vm-exit-run-a")

	// Process exits and is reaped between PidfdOpen and reading /proc/<pid>/cgroup:
	// PidfdSendSignal(fd, 0) returns ESRCH, so killScopedPIDWith treats it as exited.
	exiting := exec.Command("sleep", "60")
	if err := exiting.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = exiting.Process.Kill()
		_ = exiting.Wait()
	})
	err := killScopedPIDWith(exiting.Process.Pid, scopePath, func(int) ([]byte, error) {
		_ = exiting.Process.Kill()
		_ = exiting.Wait()
		return nil, os.ErrNotExist
	})
	if err != nil {
		t.Fatalf("killScopedPIDWith on exited process = %v, want nil", err)
	}

	// Process is still alive when /proc/<pid>/cgroup returns ENOENT:
	// must fail closed with StatusUncertain and leave the process untouched.
	alive := exec.Command("sleep", "60")
	if err := alive.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = alive.Process.Kill()
		_ = alive.Wait()
	})
	err = killScopedPIDWith(alive.Process.Pid, scopePath, func(int) ([]byte, error) {
		return nil, os.ErrNotExist
	})
	if !errs.IsUncertain(err) {
		t.Fatalf("killScopedPIDWith on live process with missing proc cgroup = %v, want StatusUncertain", err)
	}
	if err := unix.Kill(alive.Process.Pid, 0); err != nil {
		t.Fatalf("expected live process to remain untouched after fail-closed error, kill(0) = %v", err)
	}
}

func TestProcessFailsClosedWhenBootIDUnreadable(t *testing.T) {
	runDir := t.TempDir()
	backend := NewCloudHypervisor(CloudHypervisorOptions{
		CgroupRoot: t.TempDir(),
	})
	resource := hosttypes.Resource{
		VMID:     "vm-bootid",
		Instance: "run-a",
		RunDir:   runDir,
	}
	if err := fsutil.WriteJSON(filepath.Join(runDir, "process.json"), processReceipt{
		Instance:  resource.Instance,
		PID:       os.Getpid(),
		StartTime: 1,
		BootID:    "some-boot-id",
	}); err != nil {
		t.Fatal(err)
	}

	orig := bootIDPath
	bootIDPath = filepath.Join(t.TempDir(), "missing-boot-id")
	t.Cleanup(func() {
		bootIDPath = orig
	})

	_, alive, err := backend.process(resource)
	if !errs.IsUncertain(err) || alive {
		t.Fatalf("process with unreadable boot_id = alive=%v err=%v, want alive=false StatusUncertain", alive, err)
	}
}

func TestInspectSiblingScopeHandling(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("ignores_empty_and_disappearing_sibling_scopes", func(t *testing.T) {
		t.Parallel()
		cgroupRoot := t.TempDir()
		runDir := t.TempDir()
		backend := NewCloudHypervisor(CloudHypervisorOptions{
			CgroupRoot: cgroupRoot,
		})
		resource := hosttypes.Resource{
			VMID:     "vm-sib-empty",
			Instance: "run-cur",
			Dir:      runDir,
			RunDir:   runDir,
		}

		// Sibling 1: empty cgroup.procs.
		sibEmpty := filepath.Join(cgroupRoot, "vm-sib-empty-run-old1")
		if err := os.MkdirAll(sibEmpty, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sibEmpty, "cgroup.procs"), []byte(""), 0o600); err != nil {
			t.Fatal(err)
		}
		// Sibling 2: directory exists without cgroup.procs (simulates concurrent teardown ENOENT).
		sibVanishing := filepath.Join(cgroupRoot, "vm-sib-empty-run-old2")
		if err := os.MkdirAll(sibVanishing, 0o755); err != nil {
			t.Fatal(err)
		}

		obs, err := backend.Inspect(ctx, resource)
		if err != nil {
			t.Fatalf("Inspect with empty/vanishing sibling scopes = %v, want nil", err)
		}
		if obs.Alive || obs.Network {
			t.Fatalf("Inspect unexpected observation: %+v", obs)
		}
	})

	t.Run("fails_closed_on_live_sibling_scope", func(t *testing.T) {
		t.Parallel()
		cgroupRoot := t.TempDir()
		runDir := t.TempDir()
		backend := NewCloudHypervisor(CloudHypervisorOptions{
			CgroupRoot: cgroupRoot,
		})
		resource := hosttypes.Resource{
			VMID:     "vm-sib-live",
			Instance: "run-cur",
			Dir:      runDir,
			RunDir:   runDir,
		}

		sibLive := filepath.Join(cgroupRoot, "vm-sib-live-run-old")
		if err := os.MkdirAll(sibLive, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sibLive, "cgroup.procs"), []byte("12345\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		_, err := backend.Inspect(ctx, resource)
		if !errs.IsUncertain(err) {
			t.Fatalf("Inspect with live sibling scope = %v, want StatusUncertain", err)
		}
		if !strings.Contains(err.Error(), "ch.inspect.unrecorded_live_scope") {
			t.Fatalf("Inspect live sibling scope err = %v, want op ch.inspect.unrecorded_live_scope", err)
		}
	})
}
