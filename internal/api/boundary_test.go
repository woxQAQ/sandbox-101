package api

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/core"
	"github.com/woxQAQ/silo/types"
)

func signedHandler(t *testing.T, cfg BusinessConfig, actions ...types.Action) (*BusinessHandler, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Keys, err = NewStaticKeyResolver(map[string]ed25519.PublicKey{
		"issuer": pub,
	})
	if err != nil {
		t.Fatal(err)
	}
	token, err := types.SignCapability(priv, types.Capability{
		KeyID:        "issuer",
		Namespace:    "tenant",
		SandboxID:    "parent",
		Actions:      actions,
		AllowedPorts: []uint16{8000},
		ExpiresAt:    time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewBusinessHandler(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return h, "Bearer " + token
}

type scopedEngine struct {
	core.Engine

	forked    string
	destroyed types.DestroySandboxRequest
}

func (e *scopedEngine) ForkSandbox(_ context.Context, ns, key string, req types.ForkSandboxRequest) (types.Sandbox, error) {
	e.forked = ns + "/" + req.ParentSandboxID + "/" + key
	return types.Sandbox{}, nil
}

func (e *scopedEngine) DestroySandbox(_ context.Context, _, _ string, req types.DestroySandboxRequest) error {
	e.destroyed = req
	return nil
}

func TestScopeAndRevisionCannotBeOverridden(t *testing.T) {
	engine := &scopedEngine{}
	h, auth := signedHandler(t, BusinessConfig{
		Engine: engine,
	}, types.ActionSandboxFork, types.ActionSandboxDestroy, types.ActionSandboxRead)
	call := func(method, path, body string) int {
		r := httptest.NewRequest(method, "/v1/sandboxes"+path, strings.NewReader(body))
		r.Header.Set("Authorization", auth)
		r.Header.Set(HeaderIdempotencyKey, "request")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	for _, tc := range []struct {
		method string
		path   string
		body   string
		status int
	}{
		{"GET", "", "", 403},
		{"POST", "/fork", `{"parent_sandbox_id":"other","ttl_seconds":2}`, 403},
		{"POST", "/fork", `{"parent_sandbox_id":"other","parent_sandbox_id":"parent","ttl_seconds":2}`, 400},
		{"DELETE", "/parent", `{"sandbox_id":"other"}`, 400},
		{"DELETE", "/parent", `{"ſandbox_id":"other"}`, 400},
		{"DELETE", "/parent?expected_revision=5", `{"expected_revision":0}`, 400},
		{"DELETE", "/parent?expected_revision=5&expected_revision=0", "", 400},
	} {
		if got := call(tc.method, tc.path, tc.body); got != tc.status {
			t.Errorf("%+v got %d", tc, got)
		}
	}
	if engine.forked != "" || engine.destroyed.SandboxID != "" {
		t.Fatal("rejected request reached engine")
	}
	if call("POST", "/fork", `{"parent_sandbox_id":"parent","ttl_seconds":2}`) != 201 || engine.forked != "tenant/parent/request" {
		t.Fatal("authorized fork lost scope or key")
	}
	if call("DELETE", "/parent?expected_revision=5", "") != 200 || engine.destroyed.ExpectedRevision != 5 {
		t.Fatal("lost revision precondition")
	}
}

func TestAdminRequiresLiveUnixPeerAtAccept(t *testing.T) {
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "admin"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("unix", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	handler, err := NewAdminHandler(AdminConfig{
		Engine: &scopedEngine{},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := NewAdminServer(handler)
	ctx := srv.ConnContext(t.Context(), conn)
	peer, ok := PeerCredentialsFromContext(ctx)
	if !ok || peer.UID != uint32(os.Geteuid()) || peer.PID != int32(os.Getpid()) {
		t.Fatal("missing kernel identity")
	}
	conn.Close()
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()
	for _, c := range []net.Conn{conn, local} {
		// A failed lookup must never inherit a previous connection's authority.
		r := httptest.NewRequestWithContext(srv.ConnContext(ctx, c), "GET", "/v1/admin/status", nil)
		r.Header.Set("X-Uid", "0")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 403 {
			t.Fatalf("trusted peer without credentials: %d", w.Code)
		}
	}
}

func (e *scopedEngine) GetSandbox(context.Context, string, string) (types.Sandbox, error) {
	err := types.NewError(types.ErrCodeExhausted, "/private/op", "", errors.New("secret-token"))
	err.RetryAfterMs = 1001
	err.InstanceID = "private-instance"
	return types.Sandbox{}, err
}

func TestRetryResponseDoesNotReflectDiagnostics(t *testing.T) {
	h, auth := signedHandler(t, BusinessConfig{
		Engine: &scopedEngine{},
	}, types.ActionSandboxRead)
	r := httptest.NewRequest("GET", "/v1/sandboxes/parent", nil)
	r.Header.Set("Authorization", auth)
	r.Header.Set(HeaderRequestID, "/private/path")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var out types.APIError
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if w.Code != 503 || out.Recovery != types.RecoveryRetryable || w.Header().Get("Retry-After") != "2" {
		t.Fatal("unsafe backoff response")
	}
	if out.RequestID == "" || out.RequestID != w.Header().Get(HeaderRequestID) {
		t.Fatal("missing correlation ID")
	}
	for _, s := range []string{"private", "secret-token", auth} {
		if strings.Contains(w.Body.String(), s) || strings.Contains(out.RequestID, s) {
			t.Fatal("leaked diagnostics")
		}
	}
}
