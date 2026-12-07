//go:build privileged

package runtime_test

import (
	"context"
	"fmt"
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

	source := tenant.Claim(t, ctx, prefix+"-claim", types.Command{
		TTLSeconds: 600,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		Env: map[string]string{
			"CLAIM_ENV": "source",
		},
	})
	originalID := source.MustMachineID(t)
	if got := source.MustExec(t, ctx, `printf '%s' "$CLAIM_ENV"`); got != "source" {
		t.Fatalf("claim env not activated: got %q, want %q", got, "source")
	}

	sess := source.OpenSession(t, ctx)
	sess.Exec(t, ctx, "STATE=checkpoint")
	sessionID := sess.ID
	sess.Close()

	// Exercise & Verify 1: Checkpoint publication.
	cp, err := tenant.Client.Checkpoint(ctx, source.ID(), prefix+"-checkpoint", types.Command{})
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
	branches := tenant.Fork(t, ctx, prefix+"-fork", source.ID(), types.Command{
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
	for _, branch := range branches {
		id := branch.MustMachineID(t)
		if seenIDs[id] {
			t.Fatalf("fork duplicated guest machine-id: %q", id)
		}
		seenIDs[id] = true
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
	if got := source.ExecInSession(t, ctx, sessionID, `printf '%s' "$STATE"`); got != "checkpoint" {
		t.Fatalf("auto-resume lost session state: got %q, want %q", got, "checkpoint")
	}

	// Exercise & Verify 5: Mutate state, then Rollback to checkpoint restores prior state.
	source.MustExec(t, ctx, "printf mutated > /tmp/rollback-marker")
	resumedVMID := source.VMID()
	rolled, err := tenant.Client.Rollback(ctx, source.ID(), prefix+"-rollback", cp.ID)
	if err != nil {
		t.Fatalf("rollback %s: %v", source.ID(), err)
	}
	if rolled.State != types.StateRunning || rolled.VMID == "" || rolled.VMID == resumedVMID {
		t.Fatalf("rollback did not replace VM: old=%s new=%+v", resumedVMID, rolled)
	}
	source.Sandbox = rolled
	dep.Inventory.AssertExited(t, ctx, resumedVMID)
	if got := source.MustExec(t, ctx, "test ! -e /tmp/rollback-marker && printf clean"); got != "clean" {
		t.Fatalf("rollback preserved post-checkpoint disk mutation: %q", got)
	}
	if got := source.ExecInSession(t, ctx, sessionID, `printf '%s' "$STATE"`); got != "checkpoint" {
		t.Fatalf("rollback lost checkpointed shell state: got %q, want %q", got, "checkpoint")
	}

	// Exercise & Verify 6: Explicit Release tears down VM cleanly.
	finalVMID := source.VMID()
	source.Release(t, ctx, prefix+"-release-source")
	dep.Inventory.AssertExited(t, ctx, finalVMID)
}
