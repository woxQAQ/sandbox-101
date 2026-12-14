//go:build privileged

package runtime_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	rtharness "github.com/woxQAQ/silo/test/harness/runtime"
	"github.com/woxQAQ/silo/types"
)

func runMicroVMLifecycle(t *testing.T, ctx context.Context, dep *rtharness.Deployment) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Minute)
	defer cancel()

	// Setup: isolated tenant with quota sized for source + 2 forks + checkpoints.
	tenant := dep.NewTenant(t, ctx, "lifecycle", 4, 8192)
	prefix := fmt.Sprintf("e2e-%d", time.Now().UnixNano())

	source := tenant.Claim(t, ctx, prefix+"-claim", types.ClaimSandboxRequest{
		TTLSeconds: 600,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		Env: map[string]string{
			"CLAIM_ENV": "source",
		},
	})
	originalID := source.MustMachineID(t)
	originalHost := strings.TrimSpace(source.MustExec(t, ctx, "hostname"))
	if cg := strings.TrimSpace(source.MustExec(t, ctx, "cat /proc/self/cgroup")); !strings.HasSuffix(cg, "/sandbox-agent.service/workload") {
		t.Fatalf("workload not confined to sandbox-agent.service/workload cgroup: %q", cg)
	}
	if got := source.MustExec(t, ctx, `printf '%s' "$CLAIM_ENV"`); got != "source" {
		t.Fatalf("claim env not activated: got %q, want %q", got, "source")
	}

	sess := source.OpenSession(t, ctx)
	sess.Exec(t, ctx, "STATE=checkpoint")
	sessionID := sess.ID
	sess.Close()

	// Exercise & Verify 1: Checkpoint publication.
	cp, err := tenant.Client.Checkpoint(ctx, source.ID(), prefix+"-checkpoint", types.CreateCheckpointRequest{})
	if err != nil {
		t.Fatalf("checkpoint %s: %v", source.ID(), err)
	}
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		if err := tenant.Client.DeleteCheckpoint(cleanupCtx, cp.ID, prefix+"-delete-cp"); err != nil {
			t.Errorf("delete checkpoint %s: %v", cp.ID, err)
		}
	})

	// Exercise & Verify 2: 2-way Fork with distinct guest identities and replaced env.
	branches := tenant.Fork(t, ctx, prefix+"-fork", source.ID(), types.ForkRequest{
		Count: 2,
		Env: map[string]string{
			"CLAIM_ENV": "branch",
		},
	})
	if len(branches) != 2 {
		t.Fatalf("fork returned %d branches, want 2", len(branches))
	}
	seenIDs := map[string]bool{
		originalID: true,
	}
	seenHosts := map[string]bool{
		originalHost: true,
	}
	seenUUIDs := map[string]bool{
		strings.TrimSpace(source.MustExec(t, ctx, "cat /proc/sys/kernel/random/uuid")): true,
	}
	for _, branch := range branches {
		id := branch.MustMachineID(t)
		if seenIDs[id] {
			t.Fatalf("fork duplicated guest machine-id: %q", id)
		}
		seenIDs[id] = true
		host := strings.TrimSpace(branch.MustExec(t, ctx, "hostname"))
		if host == "" || seenHosts[host] {
			t.Fatalf("fork did not assign distinct hostname: %q", host)
		}
		seenHosts[host] = true
		uuid := strings.TrimSpace(branch.MustExec(t, ctx, "cat /proc/sys/kernel/random/uuid"))
		if uuid == "" || seenUUIDs[uuid] {
			t.Fatalf("fork did not produce distinct post-thaw random uuid: %q", uuid)
		}
		seenUUIDs[uuid] = true
		assertGuestClockNearHost(t, ctx, branch, "fork branch")
		if got := branch.MustExec(t, ctx, `printf '%s' "$CLAIM_ENV"`); got != "branch" {
			t.Fatalf("branch env not replaced: got %q, want %q", got, "branch")
		}
	}

	// Exercise & Verify 3: Pause tears down VMM completely.
	oldVMID := source.VMID()
	paused, err := tenant.Client.Pause(ctx, source.ID(), prefix+"-pause")
	if err != nil {
		t.Fatalf("pause %s: %v", source.ID(), err)
	}
	if paused.State != types.StatePaused || paused.VMID != "" {
		t.Fatalf("pause retained VM: %+v", paused)
	}
	dep.Inventory.AssertExited(t, ctx, oldVMID)

	// Both resources share the suspension. Removing them must leave the
	// original sandbox's RAM and writable disk available for auto-resume.
	first, err := tenant.Client.Checkpoint(ctx, source.ID(), prefix+"-paused-first", types.CreateCheckpointRequest{
		TTLSeconds: 300,
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := tenant.Client.Checkpoint(ctx, source.ID(), prefix+"-paused-second", types.CreateCheckpointRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == second.ID || first.ExpiresAt == nil || second.ExpiresAt != nil {
		t.Fatalf("paused checkpoints lack independent identity or TTL: %+v %+v", first, second)
	}
	for _, id := range []string{first.ID, second.ID} {
		if err := tenant.Client.DeleteCheckpoint(ctx, id, prefix+"-delete-"+id); err != nil {
			t.Fatal(err)
		}
	}

	// Exercise & Verify 4: 8-way concurrent Connect triggers single auto-resume
	// with preserved guest identity and live shell session state.
	var wg sync.WaitGroup
	failures := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stream, err := tenant.Client.Connect(ctx, source.ID())
			if err == nil {
				_, err = stream.Call(ctx, "info", map[string]any{}, nil)
				_ = stream.Close()
			}
			failures <- err
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatalf("concurrent auto-resume failed: %v", err)
		}
	}
	source.Refresh(t, ctx)
	if got := source.MustMachineID(t); got != originalID {
		t.Fatalf("auto-resume changed guest identity: before=%q after=%q", originalID, got)
	}
	if got := strings.TrimSpace(source.MustExec(t, ctx, "hostname")); got != originalHost {
		t.Fatalf("auto-resume changed guest hostname: before=%q after=%q", originalHost, got)
	}
	assertGuestClockNearHost(t, ctx, source, "auto-resume")
	if got := source.ExecInSession(t, ctx, sessionID, `printf '%s' "$STATE"`); got != "checkpoint" {
		t.Fatalf("auto-resume lost session state: got %q, want %q", got, "checkpoint")
	}

	// Exercise & Verify 5: Mutate state, then derive a fresh sandbox from the
	// checkpoint and release the mutated one; the derivative restores prior state.
	source.MustExec(t, ctx, "printf mutated > /tmp/rollback-marker")
	mutatedVMID := source.VMID()
	derived := tenant.ClaimCheckpoint(t, ctx, prefix+"-restore-claim", cp.ID, types.ClaimCheckpointRequest{
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if derived.Sandbox.State != types.StateRunning || derived.VMID() == "" || derived.VMID() == mutatedVMID {
		t.Fatalf("checkpoint claim did not boot a fresh VM: old=%s new=%+v", mutatedVMID, derived.Sandbox)
	}
	source.Release(t, ctx, prefix+"-release-mutated")
	dep.Inventory.AssertExited(t, ctx, mutatedVMID)
	if got := derived.MustExec(t, ctx, "test ! -e /tmp/rollback-marker && printf clean"); got != "clean" {
		t.Fatalf("checkpoint claim preserved post-checkpoint disk mutation: %q", got)
	}
	if got := derived.ExecInSession(t, ctx, sessionID, `printf '%s' "$STATE"`); got != "checkpoint" {
		t.Fatalf("checkpoint claim lost checkpointed shell state: got %q, want %q", got, "checkpoint")
	}
	source = derived

	// Exercise & Verify 6: Explicit Release tears down VM cleanly.
	finalVMID := source.VMID()
	source.Release(t, ctx, prefix+"-release-source")
	dep.Inventory.AssertExited(t, ctx, finalVMID)
}

func assertGuestClockNearHost(t *testing.T, ctx context.Context, sb *rtharness.SandboxHandle, label string) {
	t.Helper()
	raw := strings.TrimSpace(sb.MustExec(t, ctx, "date +%s"))
	guestSec, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		t.Fatalf("%s invalid guest date %%s %q: %v", label, raw, err)
	}
	hostSec := time.Now().Unix()
	diff := hostSec - guestSec
	if diff < 0 {
		diff = -diff
	}
	if diff > 15 {
		t.Fatalf("%s guest wall clock drifted from host: guest=%d host=%d diff=%ds", label, guestSec, hostSec, diff)
	}
}
