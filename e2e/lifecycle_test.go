package e2e

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func expectCode(t *testing.T, err error, code types.ErrorCode) {
	t.Helper()
	if !sdk.IsAPIError(err, code) {
		t.Fatalf("want %s, got %v", code, err)
	}
}

func runLifecycle(t *testing.T, root string) {
	ctx := t.Context()
	layout := guestImage(t, root)
	registry := newRegistry(t, root, layout)
	n := startNode(t, root, registry.policy)
	c := n.client(t, types.Capability{
		Namespace: "tenant",
		Actions: []types.Action{
			types.ActionSandboxCreate,
			types.ActionSandboxFork,
			types.ActionSandboxRead,
			types.ActionSandboxRenew,
			types.ActionSandboxSetEgress,
			types.ActionSandboxCapture,
			types.ActionSandboxPause,
			types.ActionSandboxResume,
			types.ActionSandboxDestroy,
			types.ActionSnapshotRead,
			types.ActionSnapshotDelete,
			types.ActionSessionOpen,
			types.ActionPortOpen,
		},
		AllowWakeOnAccess: true,
	})
	must(t, c.Healthz(ctx))
	t.Log("TLS registry, platform selection, zstd layers and tag refresh")
	registry.checkPulls(t, n, c)
	t.Log("importing local zstd archive with current guest binaries")
	box := n.coldBoot(t, c, guestArchive(t, root, layout))
	s, err := c.OpenSession(ctx, box.ID)
	must(t, err)
	defer s.Close()
	t.Log("workload and port streams")
	checkWorkload(t, s)
	checkPort(t, c, s, box.ID)
	box, err = c.RenewSandbox(ctx, types.RenewSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: 1,
		TTLSeconds:       900,
	})
	must(t, err)
	if box.Revision != 2 {
		t.Fatal("renew did not advance revision")
	}
	expectCode(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: 1,
	}), types.ErrCodeConflict)
	t.Log("outbound revocation with a live inbound stream")
	box = n.checkEgress(t, c, box, s)
	t.Log("online capture and independent COW restoration")
	checkCapture(t, c, box, s)
	t.Log("sleep, wake on access and explicit resume")
	box = checkSleep(t, c, box, s)
	must(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: box.Revision,
	}))
	req := types.CreateSandboxRequest{Shape: box.Shape, Source: box.Source, TTLSeconds: 600, Lifecycle: box.Lifecycle, Labels: box.Labels}
	t.Log("live and sleeping fork")
	checkFork(t, c, req)
	t.Log("daemon crash and capture replay")
	n.checkCrash(t, c, req)
	t.Log("lease expiration")
	checkExpiry(t, c, req)
	t.Log("standby takeover and eviction")
	n.checkStandby(t, c, req)
	must(t, n.admin.DeleteImage(ctx, types.DeleteImageRequest{Digest: box.Source.ID}))
	status, err := n.admin.GetNodeStatus(ctx)
	must(t, err)
	leaves, err := filepath.Glob(os.Getenv("SILO_E2E_LEAVES") + "/inst-*")
	must(t, err)
	if len(leaves) != 0 || status.AvailableCapacity != n.status.AvailableCapacity {
		t.Fatalf("after destroy: %d cgroups, available %+v, initial %+v", len(leaves), status.AvailableCapacity, n.status.AvailableCapacity)
	}
}

func (n *node) checkAccess(t *testing.T, id string) {
	ctx := t.Context()
	bad, err := sdk.NewClient(sdk.ClientConfig{
		BaseURL: "http://" + endpoint,
		Token:   "bad-signature",
	})
	must(t, err)
	_, err = bad.GetSandbox(ctx, id)
	expectCode(t, err, types.ErrCodeUnauthenticated)
	other := n.client(t, types.Capability{
		Namespace: "other",
		Actions:   []types.Action{types.ActionSandboxRead},
	})
	_, err = other.GetSandbox(ctx, id)
	expectCode(t, err, types.ErrCodeNotFound)
	narrow := n.client(t, types.Capability{
		Namespace:    "tenant",
		SandboxID:    id,
		Actions:      []types.Action{types.ActionPortOpen, types.ActionSandboxRead},
		AllowedPorts: []uint16{8181},
	})
	_, err = narrow.GetSandbox(ctx, id+"x")
	expectCode(t, err, types.ErrCodeForbidden)
	_, err = narrow.OpenSession(ctx, id)
	expectCode(t, err, types.ErrCodeForbidden)
	_, err = narrow.OpenPort(ctx, id, 8182)
	expectCode(t, err, types.ErrCodeForbidden)
}

const file = "/workspace/state"

func checkWorkload(t *testing.T, s *sdk.Session) {
	ctx := t.Context()
	shell, err := s.CreateShellSession(ctx, protocol.SessionCreateRequest{
		Env: map[string]string{
			"CHECK": "ok",
		},
	})
	must(t, err)
	r, err := s.Exec(ctx, protocol.ExecRequest{
		Command:   `printf '%s' "$CHECK"`,
		SessionID: shell,
	})
	must(t, err)
	if r.ExitCode != 0 || string(r.Stdout) != "ok" {
		t.Fatalf("shell exit %d, output %q", r.ExitCode, r.Stdout)
	}
	must(t, s.RemoveShellSession(ctx, protocol.SessionRemoveRequest{
		SessionID: shell,
	}))
	data := bytes.Repeat([]byte("state"), 35000)
	must(t, s.FSWrite(ctx, protocol.FSWriteRequest{
		Path: file,
		Mode: 0600,
	}, bytes.NewReader(data)))
	stat, err := s.FSStat(ctx, protocol.FSPathRequest{
		Path: file,
	})
	must(t, err)
	out, err := s.FSRead(ctx, protocol.FSReadRequest{
		Path: file,
	})
	must(t, err)
	if stat.Size != int64(len(data)) || !bytes.Equal(out, data) {
		t.Fatal("streamed file truncated or corrupted")
	}
}

func checkPort(t *testing.T, c *sdk.Client, s *sdk.Session, id string) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	_, err := c.OpenPort(ctx, id, 8181)
	if !errors.Is(err, sdk.ErrWorkloadPortRefused) {
		t.Fatalf("closed port: %v", err)
	}
	p, err := s.OpenPTY(ctx, protocol.PTYOpenRequest{
		Command: "/usr/bin/fixture",
		Args:    []string{"echo"},
		Cols:    80,
		Rows:    24,
	})
	must(t, err)
	defer p.Close()
	must(t, p.Resize(ctx, 96, 32))
	stop := context.AfterFunc(ctx, func() {
		_ = p.Close()
	})
	defer stop()
	line, err := bufio.NewReader(p).ReadString('\n')
	must(t, err)
	if strings.TrimSpace(line) != "READY" {
		t.Fatalf("echo server: %q", line)
	}
	conn, err := c.OpenPort(ctx, id, 8181)
	must(t, err)
	defer conn.Close()
	must(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = io.WriteString(conn, "abc\x00")
	must(t, err)
	must(t, conn.(interface{ CloseWrite() error }).CloseWrite())
	data, err := io.ReadAll(conn)
	must(t, err)
	if string(data) != "abc\x0032 96\n" {
		t.Fatalf("echo and terminal size after half-close: %q", data)
	}
	code, err := p.Wait(ctx)
	must(t, err)
	if code != 0 {
		t.Fatalf("PTY exit %d", code)
	}
}

func checkCapture(t *testing.T, c *sdk.Client, box types.Sandbox, s *sdk.Session) {
	ctx := t.Context()
	snap, err := c.CaptureSnapshot(ctx, types.CaptureSnapshotRequest{
		SandboxID: box.ID,
	})
	must(t, err)
	after, err := c.GetSandbox(ctx, box.ID)
	must(t, err)
	if after.Revision != box.Revision {
		t.Fatal("capture changed parent revision")
	}
	must(t, s.FSWrite(ctx, protocol.FSWriteRequest{
		Path: file,
		Mode: 0600,
	}, strings.NewReader("parent")))
	child, err := c.CreateSandbox(ctx, types.CreateSandboxRequest{
		Source: types.SandboxSource{
			Kind: types.SandboxSourceSnapshot,
			ID:   snap.ID,
		},
		Shape:      box.Shape,
		Lifecycle:  box.Lifecycle,
		TTLSeconds: 600,
	})
	must(t, err)
	cs, err := c.OpenSession(ctx, child.ID)
	must(t, err)
	defer cs.Close()
	info, err := cs.Info(ctx)
	must(t, err)
	if info.SandboxID != child.ID || !info.Active || info.Quiesced {
		t.Fatal("restored guest retained parent identity or freeze state")
	}
	data, err := cs.FSRead(ctx, protocol.FSReadRequest{
		Path:   file,
		Length: 5,
	})
	must(t, err)
	if string(data) != "state" {
		t.Fatal("child did not restore captured filesystem")
	}
	del := types.DeleteSnapshotRequest{
		SnapshotID: snap.ID,
	}
	expectCode(t, c.DeleteSnapshot(ctx, del), types.ErrCodeConflict)
	must(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{
		SandboxID: child.ID,
	}))
	must(t, c.DeleteSnapshot(ctx, del))
}

func checkSleep(t *testing.T, c *sdk.Client, box types.Sandbox, s *sdk.Session) types.Sandbox {
	ctx := t.Context()
	paused, err := c.PauseSandbox(ctx, types.PauseSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: box.Revision,
	})
	must(t, err)
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err = s.Info(probe); err == nil || probe.Err() != nil {
		t.Fatalf("inbound stream survived or hung on pause: %v", err)
	}
	fresh, err := c.OpenSession(ctx, box.ID)
	must(t, err)
	defer fresh.Close()
	data, err := fresh.FSRead(ctx, protocol.FSReadRequest{
		Path: file,
	})
	must(t, err)
	if string(data) != "parent" {
		t.Fatal("sleep lost writable disk")
	}
	again, err := c.PauseSandbox(ctx, types.PauseSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: paused.Revision + 1,
	})
	must(t, err)
	resumed, err := c.ResumeSandbox(ctx, types.ResumeSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: again.Revision,
	})
	must(t, err)
	if resumed.State != types.SandboxStateRunning || resumed.Revision != box.Revision+4 {
		t.Fatal("pause/resume revision mismatch")
	}
	return resumed
}

func guestRequest(source string) types.CreateSandboxRequest {
	return types.CreateSandboxRequest{
		Source: types.SandboxSource{
			Kind: types.SandboxSourceImage,
			ID:   source,
		},
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 384,
			DiskMiB:   128,
		},
		Labels: map[string]string{
			"project": "test=a+b",
		},
		Lifecycle: types.LifecyclePolicy{
			OnExpire:     types.ExpireActionDestroy,
			WakeOnAccess: true,
		},
		TTLSeconds: 600,
	}
}

func (n *node) coldBoot(t *testing.T, c *sdk.Client, imagePath string) types.Sandbox {
	ctx := t.Context()
	image, err := n.admin.ImportImage(ctx, types.ImportImageRequest{Reference: imagePath})
	must(t, err)
	req := guestRequest(image.Digest)
	_, err = n.admin.SetDraining(ctx, types.SetDrainingRequest{
		Draining: true,
	})
	must(t, err)
	_, err = c.CreateSandbox(ctx, req)
	expectCode(t, err, types.ErrCodeUnavailable)
	_, err = n.admin.SetDraining(ctx, types.SetDrainingRequest{})
	must(t, err)
	t.Log("cold boot")
	box, err := c.CreateSandbox(ctx, req, sdk.WithIdempotencyKey("cold"))
	must(t, err)
	replay, err := c.CreateSandbox(ctx, req, sdk.WithIdempotencyKey("cold"))
	must(t, err)
	leaves, err := filepath.Glob(os.Getenv("SILO_E2E_LEAVES") + "/inst-*/cgroup.procs")
	must(t, err)
	if len(leaves) != 1 {
		t.Fatal("expected a single live VMM cgroup after replay")
	}
	if replay.ID != box.ID || box.Revision != 1 || box.State != types.SandboxStateRunning {
		t.Fatal("create replay did not resolve to the same running sandbox")
	}
	del := types.DeleteImageRequest{
		Digest: image.Digest,
	}
	expectCode(t, n.admin.DeleteImage(ctx, del), types.ErrCodeConflict)
	n.checkAccess(t, box.ID)
	page, err := c.ListSandboxes(ctx, types.ListSandboxesRequest{
		Labels: req.Labels,
		States: []types.SandboxState{types.SandboxStateRunning},
		Limit:  1,
	})
	must(t, err)
	if len(page.Sandboxes) != 1 || page.Sandboxes[0].ID != box.ID {
		t.Fatal("missing sandbox in filtered page")
	}
	return box
}
