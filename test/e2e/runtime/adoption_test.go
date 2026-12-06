//go:build linux && privileged

package runtime_test

import (
	"context"
	"syscall"
	"testing"

	rtharness "github.com/woxQAQ/haven/test/harness/runtime"
	"github.com/woxQAQ/haven/types"
)

func runLiveDaemonAdoption(t *testing.T, ctx context.Context, dep *rtharness.Deployment) {
	// Setup: isolated tenant with one golden build + claimed sandbox + live shell state.
	tenant := dep.NewTenant(t, ctx, "adoption", 2, 4096)
	cp := tenant.Build(t, ctx, "adoption-build", "")
	sb := tenant.Claim(t, ctx, "adoption-claim", types.Command{
		SnapshotID: cp.SnapshotID,
		TTLSeconds: 900,
		Policy:     types.Policy{Mode: types.PolicyModeNone},
	})

	before := dep.Inventory.AssertVerified(t, ctx, sb.VMID())
	dep.Inventory.RecordProof(t, dep.Artifacts, "before", before)
	identity := sb.MustMachineID(t)

	sess := sb.OpenSession(t, ctx)
	sess.Exec(t, ctx, "ADOPTION_STATE=alive")
	sessionID := sess.ID
	sess.Close()

	// Exercise: SIGKILL Haven and restart it against the same state directory.
	dep.KillAndRestart(t, ctx)

	// Verify: exact VMM process survived and was adopted with unchanged guest identity and shell state.
	if err := syscall.Kill(before.PID, 0); err != nil {
		t.Fatalf("VMM PID %d died with Haven: %v", before.PID, err)
	}
	after := dep.Inventory.AssertVerified(t, ctx, before.ID)
	if after.PID != before.PID || after.StartTime != before.StartTime || after.Instance != before.Instance {
		t.Fatalf("daemon restart did not adopt exact live VMM: before=%+v after=%+v", before, after)
	}
	dep.Inventory.RecordProof(t, dep.Artifacts, "after", after)

	if got := sb.MustMachineID(t); got != identity {
		t.Fatalf("daemon restart changed guest machine-id: before=%q after=%q", identity, got)
	}
	if got := sb.ExecInSession(t, ctx, sessionID, `printf '%s' "$ADOPTION_STATE"`); got != "alive" {
		t.Fatalf("daemon adoption lost live guest shell state: got %q, want %q", got, "alive")
	}
	t.Logf(
		"SIGKILLed Haven; adopted PID=%d start=%d instance=%s with unchanged machine-id and live shell state",
		after.PID, after.StartTime, after.Instance,
	)
}
