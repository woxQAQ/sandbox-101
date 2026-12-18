package e2e

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func (n *node) checkStandby(t *testing.T, c *sdk.Client, req types.CreateSandboxRequest) {
	t.Helper()
	ctx := t.Context()
	var boxes []string
	defer func() {
		for _, id := range boxes {
			if err := c.DestroySandbox(ctx, types.DestroySandboxRequest{SandboxID: id}); err != nil {
				t.Errorf("destroy %s: %v", id, err)
			}
		}
		_, err := n.admin.SetDraining(ctx, types.SetDrainingRequest{Draining: true})
		must(t, err)
		waitVMMs(t, 0)
	}()
	create := func() string {
		t.Helper()
		box, err := c.CreateSandbox(ctx, req)
		must(t, err)
		boxes = append(boxes, box.ID)
		return box.ID
	}

	// Earlier expired instances may still be releasing. Start two guests
	// and wait for both remaining cores to be filled by the cache.
	create()
	create()
	warm := waitVMMs(t, 4)
	n.checkAvailableCPU(t, 2)
	hit := create()
	checkStandbyGuest(t, c, hit)
	if after := waitVMMs(t, 4); !maps.Equal(warm, after) {
		t.Fatalf("matching Create replaced a VMM: before %v, after %v", warm, after)
	}
	n.checkAvailableCPU(t, 1)

	// A different shape cannot claim the last standby. With no spare core,
	// it must replace that VMM while all three original active VMMs survive.
	req.Shape.MemoryMiB = 512
	create()

	// Check immediately so a later maintenance pass cannot hide an
	// overcommit at the point Create returned.
	final, leaves := vmmSnapshot(t)
	n.checkAvailableCPU(t, 0)
	survivors := 0
	for leaf, pid := range final {
		if warm[leaf] == pid {
			survivors++
		}
	}
	if leaves != 4 || len(final) != 4 || survivors != 3 {
		t.Fatalf("expected one eviction: before %v, after %v (%d leaves)", warm, final, leaves)
	}
	// Retire the unmatched guest and let a spare take the last slot.
	// Fork needs that slot even though its parent matches the hot tuple.
	must(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{SandboxID: boxes[3]}))
	boxes = boxes[:3]
	warm = waitVMMs(t, 4)
	child, err := c.ForkSandbox(ctx, types.ForkSandboxRequest{ParentSandboxID: hit, TTLSeconds: 300})
	must(t, err)
	boxes = append(boxes, child.ID)
	n.checkAvailableCPU(t, 0)
	if after, leaves := vmmSnapshot(t); leaves != 4 || maps.Equal(after, warm) {
		t.Fatalf("fork failed to replace a standby: %v -> %v", warm, after)
	}
	for _, id := range boxes {
		checkStandbyGuest(t, c, id)
	}
}

func (n *node) checkAvailableCPU(t *testing.T, available uint32) {
	t.Helper()
	status, err := n.admin.GetNodeStatus(t.Context())
	must(t, err)
	if got := status.AvailableCapacity.VCPUs; got != available {
		t.Fatalf("got %d schedulable cores, want %d", got, available)
	}
}

func vmmSnapshot(t *testing.T) (map[string]string, int) {
	t.Helper()
	leaves, err := filepath.Glob(os.Getenv("SILO_E2E_LEAVES") + "/inst-*")
	must(t, err)
	live := make(map[string]string)
	for _, leaf := range leaves {
		data, err := os.ReadFile(leaf + "/cgroup.procs")
		if os.IsNotExist(err) {
			continue
		}
		must(t, err)
		if pid := strings.TrimSpace(string(data)); pid != "" {
			live[filepath.Base(leaf)] = pid
		}
	}
	return live, len(leaves)
}

// A populated leaf can still be booting. Allow the set to settle across
// maintenance ticks before sampling identities or requesting a takeover.
func waitVMMs(t *testing.T, count int) map[string]string {
	t.Helper()
	var last map[string]string
	var since time.Time
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		live, leaves := vmmSnapshot(t)
		if leaves != count || len(live) != count || !maps.Equal(last, live) {
			since = time.Now()
		} else if count == 0 || time.Since(since) >= time.Second {
			return live
		}
		last = live
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("waiting for %d populated VMM cgroups, last observed %v", count, last)
	return nil
}

func checkStandbyGuest(t *testing.T, c *sdk.Client, id string) {
	t.Helper()
	ctx := t.Context()
	s, err := c.OpenSession(ctx, id)
	must(t, err)
	defer s.Close()
	info, err := s.Info(ctx)
	must(t, err)
	if info.SandboxID != id || !info.Active || info.Quiesced {
		t.Fatalf("guest %s did not activate: %+v", id, info)
	}
	result, err := s.Exec(ctx, protocol.ExecRequest{Command: "printf ready"})
	must(t, err)
	if result.ExitCode != 0 || string(result.Stdout) != "ready" {
		t.Fatalf("guest %s: exit %d, output %q", id, result.ExitCode, result.Stdout)
	}
}
