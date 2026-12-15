package runtime

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

// TenantScope is a Fresh Tenant Fixture with Creation Methods that register
// bounded t.Cleanup teardown automatically so scenarios cannot leak VMs.
type TenantScope struct {
	dep      *Deployment
	Client   *sdk.Client
	TenantID string
}

// Shape returns the standard test VM shape for this deployment.
func (ts *TenantScope) Shape() types.Shape {
	return types.Shape{
		VCPUs:     1,
		MemoryMiB: ts.dep.MemoryMiB,
		DiskMiB:   512,
	}
}

// Build synchronously creates a tenant template from the deployment's image.
func (ts *TenantScope) Build(t *testing.T, ctx context.Context, key, warmup string) types.Template {
	t.Helper()
	tpl, err := ts.Client.CreateTemplate(ctx, key, types.CreateTemplateRequest{
		Image:  ts.dep.Image,
		Shape:  ts.Shape(),
		Warmup: warmup,
	})
	if err != nil || tpl.ID == "" {
		t.Fatalf("create template %s failed: %+v: %v", key, tpl, err)
	}
	return tpl
}

// Claim provisions a sandbox and registers automatic Release cleanup on t.
func (ts *TenantScope) Claim(t *testing.T, ctx context.Context, key string, req types.ClaimSandboxRequest) *SandboxHandle {
	t.Helper()
	if req.Image == "" && req.TemplateID == "" {
		req.Image = ts.dep.Image
	}
	if req.Image != "" && req.Shape == nil {
		shape := ts.Shape()
		req.Shape = &shape
	}
	if req.TTLSeconds == 0 {
		req.TTLSeconds = 600
	}
	delivery, err := ts.Client.Claim(ctx, key, req)
	if err != nil {
		t.Fatalf("claim %s failed: %v", key, err)
	}
	return ts.track(t, delivery.Sandbox)
}

// ClaimCheckpoint tracks the newly cloned sandbox for automatic release.
func (ts *TenantScope) ClaimCheckpoint(t *testing.T, ctx context.Context, key, id string, req types.ClaimCheckpointRequest) *SandboxHandle {
	t.Helper()
	if req.TTLSeconds == 0 {
		req.TTLSeconds = 600
	}
	delivery, err := ts.Client.ClaimCheckpoint(ctx, id, key, req)
	if err != nil {
		t.Fatalf("claim checkpoint %s failed: %v", id, err)
	}
	return ts.track(t, delivery.Sandbox)
}

// Fork clones branches from sandboxID and registers automatic Release cleanup for each.
func (ts *TenantScope) Fork(t *testing.T, ctx context.Context, key, sandboxID string, req types.ForkRequest) []*SandboxHandle {
	t.Helper()
	delivery, err := ts.Client.Fork(ctx, sandboxID, key, req)
	if err != nil {
		t.Fatalf("fork %s from %s failed: %v", key, sandboxID, err)
	}
	handles := make([]*SandboxHandle, 0, len(delivery.Sandboxes))
	for _, sb := range delivery.Sandboxes {
		handles = append(handles, ts.track(t, sb))
	}
	return handles
}

// CreateCredentials creates an immutable host-only credentials version for this tenant.
func (ts *TenantScope) CreateCredentials(t *testing.T, ctx context.Context, req types.CredentialsRequest) types.CredentialsVersion {
	t.Helper()
	ver, err := ts.Client.CreateCredentials(ctx, req)
	if err != nil || ver.Version == "" {
		t.Fatalf("create credentials failed: %+v: %v", ver, err)
	}
	return ver
}

func (ts *TenantScope) track(t *testing.T, sb types.Sandbox) *SandboxHandle {
	t.Helper()
	h := &SandboxHandle{
		scope:   ts,
		Sandbox: sb,
	}
	t.Cleanup(func() {
		if h.released {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := ts.Client.Release(cleanupCtx, h.Sandbox.ID, "cleanup-"+h.Sandbox.ID); err != nil {
			t.Errorf("cleanup release sandbox %s: %v", h.Sandbox.ID, err)
		}
	})
	return h
}

// SandboxHandle provides domain-level operations and Custom Assertions on one
// live sandbox without exposing raw SDK framing boilerplate in test specs.
type SandboxHandle struct {
	scope    *TenantScope
	Sandbox  types.Sandbox
	released bool
}

func (h *SandboxHandle) ID() string {
	return h.Sandbox.ID
}

func (h *SandboxHandle) VMID() string {
	return h.Sandbox.VMID
}

// Refresh reloads the sandbox view from Silo and updates h.Sandbox.
func (h *SandboxHandle) Refresh(t *testing.T, ctx context.Context) types.Sandbox {
	t.Helper()
	sb, err := h.scope.Client.Get(ctx, h.Sandbox.ID)
	if err != nil {
		t.Fatalf("get sandbox %s: %v", h.Sandbox.ID, err)
	}
	h.Sandbox = sb
	return sb
}

// MustExec runs command inside the guest and fails t if exit code != 0 or RPC fails.
func (h *SandboxHandle) MustExec(t *testing.T, ctx context.Context, command string) string {
	t.Helper()
	code, stdout, stderr, err := h.Exec(ctx, command)
	if err != nil || code != 0 {
		t.Fatalf("guest exec in %s failed: err=%v code=%d stdout=%q stderr=%q cmd=%q", h.Sandbox.ID, err, code, stdout, stderr, command)
	}
	return stdout
}

// StartDetached launches command as a detached guest process and returns its process_id.
func (h *SandboxHandle) StartDetached(t *testing.T, ctx context.Context, command string) string {
	t.Helper()
	conn, err := h.scope.Client.Connect(ctx, h.Sandbox.ID)
	if err != nil {
		t.Fatalf("connect for detached exec on %s: %v", h.Sandbox.ID, err)
	}
	defer func() {
		_ = conn.Close()
	}()
	reply, err := conn.Call(ctx, "exec", map[string]any{
		"command": command,
		"detach":  true,
	}, nil)
	if err != nil {
		t.Fatalf("detached exec on %s failed: %v (reply=%+v)", h.Sandbox.ID, err, reply)
	}
	id, _ := reply["process_id"].(string)
	if id == "" {
		t.Fatalf("detached exec on %s missing process_id: %+v", h.Sandbox.ID, reply)
	}
	return id
}

// Exec runs command inside the guest and returns exit code, stdout, stderr, and error.
func (h *SandboxHandle) Exec(ctx context.Context, command string) (int, string, string, error) {
	conn, err := h.scope.Client.Connect(ctx, h.Sandbox.ID)
	if err != nil {
		return -1, "", "", err
	}
	defer func() {
		_ = conn.Close()
	}()
	var stdout, stderr bytes.Buffer
	code, err := conn.Exec(ctx, command, &stdout, &stderr)
	return code, stdout.String(), stderr.String(), err
}

// MustMachineID reads /etc/machine-id inside the guest and verifies it is 32 hex chars.
func (h *SandboxHandle) MustMachineID(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id := h.MustExec(t, ctx, "cat /etc/machine-id")
	if len(strings.TrimSpace(id)) != 32 {
		t.Fatalf("invalid guest machine-id in %s: %q", h.Sandbox.ID, id)
	}
	return id
}

// OpenSession creates a persistent interactive shell session inside the guest.
func (h *SandboxHandle) OpenSession(t *testing.T, ctx context.Context) *GuestSession {
	t.Helper()
	conn, err := h.scope.Client.Connect(ctx, h.Sandbox.ID)
	if err != nil {
		t.Fatalf("connect for session on %s: %v", h.Sandbox.ID, err)
	}
	reply, err := conn.Call(ctx, "session_create", map[string]any{}, nil)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("session_create on %s: %v", h.Sandbox.ID, err)
	}
	id, _ := reply["session_id"].(string)
	if id == "" {
		_ = conn.Close()
		t.Fatalf("empty session_id on %s: %+v", h.Sandbox.ID, reply)
	}
	return &GuestSession{
		conn: conn,
		ID:   id,
	}
}

// ExecInSession connects fresh to h and runs command inside an existing sessionID.
func (h *SandboxHandle) ExecInSession(t *testing.T, ctx context.Context, sessionID, command string) string {
	t.Helper()
	conn, err := h.scope.Client.Connect(ctx, h.Sandbox.ID)
	if err != nil {
		t.Fatalf("reconnect %s for session %s: %v", h.Sandbox.ID, sessionID, err)
	}
	defer func() {
		_ = conn.Close()
	}()
	var stdout bytes.Buffer
	_, err = conn.Call(ctx, "exec", map[string]any{
		"session_id": sessionID,
		"command":    command,
	}, func(frame *pb.Frame) error {
		_, err := stdout.Write(frame.Data)
		return err
	})
	if err != nil {
		t.Fatalf("session %s exec %q on %s: %v", sessionID, command, h.Sandbox.ID, err)
	}
	return stdout.String()
}

// Release explicitly releases the sandbox and marks it done for t.Cleanup.
func (h *SandboxHandle) Release(t *testing.T, ctx context.Context, key string) types.Sandbox {
	t.Helper()
	sb, err := h.scope.Client.Release(ctx, h.Sandbox.ID, key)
	if err != nil {
		t.Fatalf("release %s: %v", h.Sandbox.ID, err)
	}
	h.Sandbox = sb
	h.released = true
	return sb
}

// GuestSession drives a persistent interactive shell session inside a sandbox.
type GuestSession struct {
	conn *sdk.Connection
	ID   string
}

// Exec runs command inside this open session and returns its output.
func (s *GuestSession) Exec(t *testing.T, ctx context.Context, command string) string {
	t.Helper()
	var stdout bytes.Buffer
	_, err := s.conn.Call(ctx, "exec", map[string]any{
		"session_id": s.ID,
		"command":    command,
	}, func(frame *pb.Frame) error {
		_, err := stdout.Write(frame.Data)
		return err
	})
	if err != nil {
		t.Fatalf("session %s exec %q: %v", s.ID, command, err)
	}
	return stdout.String()
}

// Close closes the underlying SDK stream for this session.
func (s *GuestSession) Close() {
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
}
