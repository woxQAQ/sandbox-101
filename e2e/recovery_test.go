package e2e

import (
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func (n *node) checkCrash(t *testing.T, c *sdk.Client, req types.CreateSandboxRequest) {
	ctx := t.Context()
	req.Egress = probePolicy(t, n)
	box, err := c.CreateSandbox(ctx, req)
	must(t, err)
	_, err = n.admin.SetDraining(ctx, types.SetDrainingRequest{Draining: true})
	must(t, err)
	before := waitVMMs(t, 1)
	capture := types.CaptureSnapshotRequest{SandboxID: box.ID}
	key := sdk.WithIdempotencyKey("interrupted-capture")
	done := make(chan error, 1)
	// Freeze only the VMM so the guest cannot answer QuiesceGuest. Seeing
	// capturing over the API proves that the idempotency write committed.
	freezer := os.Getenv("SILO_E2E_LEAVES") + "/cgroup.freeze"
	must(t, os.WriteFile(freezer, []byte("1"), 0600))
	defer os.WriteFile(freezer, []byte("0"), 0600)
	go func() {
		_, err := c.CaptureSnapshot(ctx, capture, key)
		done <- err
	}()
	target := waitCapturing(t, c, box.ID)
	must(t, n.daemon.Process.Kill())
	if <-n.done == nil || <-done == nil {
		t.Fatal("capture was not interrupted")
	}
	must(t, os.WriteFile(freezer, []byte("0"), 0600))
	root := os.Getenv("SILO_E2E_ROOT")
	n.daemon = exec.Command("../bin/silo", "serve", "--config", root+"/node.json")
	n.done = start(t, n.daemon, root+"/admin.sock")
	_, err = c.CaptureSnapshot(ctx, capture, key)
	expectCode(t, err, types.ErrCodeOutcomeUnknown)
	if api, _ := sdk.AsAPIError(err); api.TargetID != target {
		t.Fatalf("lost capture target %s: %+v", target, api)
	}
	_, err = c.GetSnapshot(ctx, target)
	expectCode(t, err, types.ErrCodeNotFound)
	current, err := c.GetSandbox(ctx, box.ID)
	must(t, err)
	after, _ := vmmSnapshot(t)
	for leaf, pid := range before {
		if after[leaf] != pid {
			t.Fatal("original VMM was replaced")
		}
	}
	if current.Revision != box.Revision || current.State != types.SandboxStateRunning {
		t.Fatalf("adoption changed sandbox: %+v", current)
	}
	checkStandbyGuest(t, c, box.ID)
	session, err := c.OpenSession(ctx, box.ID)
	must(t, err)
	defer session.Close()
	result, err := execProbe(ctx, session, "reflect")
	must(t, err)
	checkProbe(t, "reflect", result)
	must(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{SandboxID: box.ID}))
	_, err = n.admin.SetDraining(ctx, types.SetDrainingRequest{})
	must(t, err)
}

func waitCapturing(t *testing.T, c *sdk.Client, id string) string {
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		page, err := c.ListSnapshots(t.Context(), types.ListSnapshotsRequest{SourceSandboxID: id, States: []types.SnapshotState{types.SnapshotStateCapturing}})
		must(t, err)
		if len(page.Snapshots) == 1 {
			return page.Snapshots[0].ID
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no in-flight capture")
	return ""
}

func checkExpiry(t *testing.T, c *sdk.Client, req types.CreateSandboxRequest) {
	ctx := t.Context()
	for _, state := range []types.SandboxState{types.SandboxStatePaused, types.SandboxStateDestroyed} {
		req.Lifecycle.OnExpire = types.ExpireActionDestroy
		if state == types.SandboxStatePaused {
			req.Lifecycle.OnExpire = types.ExpireActionPause
		}
		box, err := c.CreateSandbox(ctx, req)
		must(t, err)
		lease, err := c.RenewSandbox(ctx, types.RenewSandboxRequest{SandboxID: box.ID, TTLSeconds: 1})
		must(t, err)
		for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
			box, err = c.GetSandbox(ctx, box.ID)
			must(t, err)
			if box.State != types.SandboxStateRunning {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if box.State != state || box.Revision != lease.Revision+1 || time.Now().Before(lease.ExpiresAt) {
			t.Fatalf("expected %s on expiry, got %+v", state, box)
		}
		if state == types.SandboxStatePaused {
			must(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{SandboxID: box.ID}))
		}
	}
}
