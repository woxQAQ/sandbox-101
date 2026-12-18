// Both SDK suites run their native clients inside the existing KVM test's
// namespaces. The overlay selects this lifecycle without changing the engine.
package e2e

import (
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func runLifecycle(t *testing.T, root string) {
	n := startNode(t, root, nil)
	layout := guestImage(t, root)
	must(t, os.WriteFile(root+"/seed", n.private.Seed(), 0o600))
	run := func(target string) {
		cmd := exec.CommandContext(t.Context(), os.Getenv("SILO_SDK_RUNTIME"), os.Getenv("SILO_SDK_CASE"))
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		cmd.Env = append(os.Environ(), "SILO_SDK_URL=http://"+endpoint, "SILO_SDK_IMAGE="+layout, "SILO_SDK_TARGET="+target,
			"SILO_SDK_HEADER="+headerSecret, "SILO_SDK_TOKEN="+tokenSecret)
		must(t, cmd.Run())
	}
	run("")
	id, err := os.ReadFile(root + "/sandbox")
	must(t, err)
	run(interruptCapture(t, n, string(id)))
	status, err := n.admin.GetNodeStatus(t.Context())
	must(t, err)
	if status.AvailableCapacity != n.status.TotalCapacity {
		t.Fatalf("resources still charged: %+v", status.AvailableCapacity)
	}
}

// Leave a real crossed-effect operation for the SDK to replay after restart.
func interruptCapture(t *testing.T, n *node, id string) string {
	ctx := t.Context()
	c := n.client(t, types.Capability{
		Namespace: "sdk",
		Actions:   []types.Action{types.ActionSandboxCapture, types.ActionSnapshotRead},
	})
	freezer := os.Getenv("SILO_E2E_LEAVES") + "/cgroup.freeze"
	must(t, os.WriteFile(freezer, []byte("1"), 0o600))
	defer os.WriteFile(freezer, []byte("0"), 0o600)
	done := make(chan error, 1)
	go func() {
		_, err := c.CaptureSnapshot(ctx, types.CaptureSnapshotRequest{
			SandboxID: id,
		}, sdk.WithIdempotencyKey("crash"))
		done <- err
	}()
	var target string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		page, err := c.ListSnapshots(ctx, types.ListSnapshotsRequest{
			SourceSandboxID: id,
			States:          []types.SnapshotState{types.SnapshotStateCapturing},
		})
		must(t, err)
		if len(page.Snapshots) == 1 {
			target = page.Snapshots[0].ID
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if target == "" {
		t.Fatal("missing in-flight capture")
	}
	must(t, n.daemon.Process.Kill())
	if <-n.done == nil || <-done == nil {
		t.Fatal("capture completed before crash")
	}
	must(t, os.WriteFile(freezer, []byte("0"), 0o600))
	root := os.Getenv("SILO_E2E_ROOT")
	start(t, exec.Command("../bin/silo", "serve", "--config", root+"/node.json"), root+"/admin.sock")
	return target
}
