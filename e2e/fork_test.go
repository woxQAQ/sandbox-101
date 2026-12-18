package e2e

import (
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func checkFork(t *testing.T, c *sdk.Client, req types.CreateSandboxRequest) {
	t.Helper()
	ctx := t.Context()
	req.Labels = map[string]string{"parent": "only"}
	parent, err := c.CreateSandbox(ctx, req)
	must(t, err)
	live := map[string]bool{parent.ID: true}
	defer func() {
		for id := range live {
			if err := c.DestroySandbox(ctx, types.DestroySandboxRequest{SandboxID: id}); err != nil {
				t.Errorf("destroy %s: %v", id, err)
			}
		}
	}()
	if parent.State != types.SandboxStateRunning || !maps.Equal(parent.Labels, req.Labels) {
		t.Fatalf("expected labeled running parent, got %s with %v", parent.State, parent.Labels)
	}
	s, err := c.OpenSession(ctx, parent.ID)
	must(t, err)
	defer s.Close()
	shell := forkParentShell(t, s)
	host := forkHostname(t, s, shell)
	writeBranch(t, s, "running")

	t.Log("fork with a live parent shell")
	child := forkBranch(t, c, parent, live)
	first, err := c.OpenSession(ctx, child.ID)
	must(t, err)
	defer first.Close()
	checkForkSession(t, first, child, shell)
	firstHost := forkHostname(t, first, "")
	if firstHost == host || forkHostname(t, s, shell) != host {
		t.Fatal("running fork failed to separate guest hostnames")
	}
	checkBranch(t, first, "running")
	writeBranch(t, first, "first")
	checkBranch(t, s, "running")
	writeBranch(t, s, "paused")
	checkBranch(t, first, "first")

	t.Log("fork from sleep and retire the resumed parent")
	paused, err := c.PauseSandbox(ctx, types.PauseSandboxRequest{
		SandboxID:        parent.ID,
		ExpectedRevision: parent.Revision,
	})
	must(t, err)
	if paused.State != types.SandboxStatePaused {
		t.Fatalf("parent state before fork: %s", paused.State)
	}
	child = forkBranch(t, c, paused, live)
	second, err := c.OpenSession(ctx, child.ID)
	must(t, err)
	defer second.Close()
	checkForkSession(t, second, child, shell)
	if h := forkHostname(t, second, ""); h == host || h == firstHost {
		t.Fatalf("paused fork reused hostname %q", h)
	}
	checkBranch(t, second, "paused")
	writeBranch(t, second, "second")
	resumed, err := c.ResumeSandbox(ctx, types.ResumeSandboxRequest{
		SandboxID:        parent.ID,
		ExpectedRevision: paused.Revision,
	})
	must(t, err)
	fresh, err := c.OpenSession(ctx, resumed.ID)
	must(t, err)
	defer fresh.Close()
	checkBranch(t, fresh, "paused")
	writeBranch(t, fresh, "resumed")
	must(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{
		SandboxID:        parent.ID,
		ExpectedRevision: resumed.Revision,
	}))
	delete(live, parent.ID)
	checkBranch(t, second, "second")
	checkBranch(t, first, "first")
}

func forkBranch(t *testing.T, c *sdk.Client, parent types.Sandbox, live map[string]bool) types.Sandbox {
	t.Helper()
	ctx := t.Context()
	before := forkSnapshots(t, c)
	req := types.ForkSandboxRequest{ParentSandboxID: parent.ID, TTLSeconds: 300}
	if parent.State == types.SandboxStatePaused {
		req.Labels = map[string]string{"branch": "paused"}
	}
	key := sdk.WithIdempotencyKey("fork-" + string(parent.State))
	child, err := c.ForkSandbox(ctx, req, key)
	must(t, err)
	if live[child.ID] {
		t.Fatalf("fork reused sandbox %s", child.ID)
	}
	live[child.ID] = true
	replay, err := c.ForkSandbox(ctx, req, key)
	must(t, err)
	live[replay.ID] = true
	if replay.ID != child.ID || replay.Revision != child.Revision || !replay.ExpiresAt.Equal(child.ExpiresAt) {
		t.Fatalf("fork replay changed child %s to %s or modified its lease or revision", child.ID, replay.ID)
	}
	if after := forkSnapshots(t, c); !slices.Equal(before, after) {
		t.Fatalf("fork changed snapshot files from %v to %v", before, after)
	}
	current, err := c.GetSandbox(ctx, parent.ID)
	must(t, err)
	if current.State != parent.State || current.Revision != parent.Revision || !current.ExpiresAt.Equal(parent.ExpiresAt) {
		t.Fatalf("fork changed parent %s revision %d expiry %v to %s revision %d expiry %v",
			parent.State, parent.Revision, parent.ExpiresAt, current.State, current.Revision, current.ExpiresAt)
	}
	if child.State != types.SandboxStateRunning || child.Revision != 1 || child.Shape != parent.Shape || child.Source != parent.Source {
		t.Fatalf("unexpected fork state %s revision %d shape %+v source %+v", child.State, child.Revision, child.Shape, child.Source)
	}
	if !maps.Equal(child.Labels, req.Labels) || !maps.Equal(current.Labels, parent.Labels) {
		t.Fatalf("unexpected labels on parent %v or child %v", current.Labels, child.Labels)
	}
	if ttl := child.ExpiresAt.Sub(child.CreatedAt); ttl != time.Duration(req.TTLSeconds)*time.Second {
		t.Fatalf("fork lease duration %v", ttl)
	}
	return child
}

// Pause owns a private snapshot that must survive the fork unchanged.
func forkSnapshots(t *testing.T, c *sdk.Client) []string {
	t.Helper()
	page, err := c.ListSnapshots(t.Context(), types.ListSnapshotsRequest{})
	must(t, err)
	if len(page.Snapshots) != 0 {
		t.Fatalf("unexpected public snapshots: %v", page.Snapshots)
	}
	root := filepath.Join(os.Getenv("SILO_E2E_ROOT"), "data", "snapshots")
	var paths []string
	must(t, filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		paths = append(paths, path)
		return err
	}))
	return paths
}

func checkForkSession(t *testing.T, s *sdk.Session, child types.Sandbox, shell string) {
	t.Helper()
	info, err := s.Info(t.Context())
	must(t, err)
	if info.SandboxID != child.ID || !info.Active || info.Quiesced {
		t.Fatalf("fork %s reported guest state %+v", child.ID, info)
	}
	_, err = s.Exec(t.Context(), protocol.ExecRequest{SessionID: shell, Command: "true"})
	if guest, ok := errors.AsType[*protocol.GuestError](err); !ok || guest.Code != protocol.GuestErrNotFound {
		t.Fatalf("expected missing parent shell in %s, got %v", child.ID, err)
	}
}

func forkParentShell(t *testing.T, s *sdk.Session) string {
	t.Helper()
	ctx := t.Context()
	shell, err := s.CreateShellSession(ctx, protocol.SessionCreateRequest{})
	must(t, err)
	// A disk-backed marker here would let a disk-only clone pass.
	probe, err := s.Exec(ctx, protocol.ExecRequest{SessionID: shell, Command: "stat -f -c %T /dev/shm"})
	must(t, err)
	if probe.ExitCode != 0 || strings.TrimSpace(string(probe.Stdout)) != "tmpfs" {
		t.Fatalf("expected tmpfs at /dev/shm, got %q (%s)", probe.Stdout, probe.Stderr)
	}
	return shell
}

func forkHostname(t *testing.T, s *sdk.Session, shell string) string {
	t.Helper()
	r, err := s.Exec(t.Context(), protocol.ExecRequest{SessionID: shell, Command: "uname -n"})
	must(t, err)
	host := strings.TrimSpace(string(r.Stdout))
	if r.ExitCode != 0 || host == "" {
		t.Fatalf("guest hostname exit %d: %s", r.ExitCode, r.Stderr)
	}
	return host
}

var branchPaths = [...]string{file, "/dev/shm/state"}

func writeBranch(t *testing.T, s *sdk.Session, value string) {
	t.Helper()
	for _, path := range branchPaths {
		must(t, s.FSWrite(t.Context(), protocol.FSWriteRequest{
			Path:     path,
			Mode:     0600,
			Truncate: true,
		}, strings.NewReader(value)))
	}
}

func checkBranch(t *testing.T, s *sdk.Session, want string) {
	t.Helper()
	for _, path := range branchPaths {
		data, err := s.FSRead(t.Context(), protocol.FSReadRequest{Path: path})
		must(t, err)
		if string(data) != want {
			t.Fatalf("%s: got %q, want %q", path, data, want)
		}
	}
}
