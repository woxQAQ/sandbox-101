package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

func TestCreateTemplate(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var request types.CreateTemplateRequest
		if r.URL.Path != "/v1/templates" || r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != "build-key" {
			t.Errorf("unexpected create-template request %s %s", r.Method, r.URL)
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Image != "fixture-image" || request.Shape.VCPUs != 1 {
			t.Errorf("unexpected create-template request %+v, %v", request, err)
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(types.Template{
			ID: "tpl-built",
		})
	}))
	defer server.Close()
	dir := t.TempDir()
	token, intent := filepath.Join(dir, "token"), filepath.Join(dir, "build.json")
	if err := os.WriteFile(token, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(intent, []byte(`{"image":"fixture-image","shape":{"vcpus":1}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runWithOutput([]string{
		"--endpoint",
		server.URL,
		"--token-file",
		token,
		"--key",
		"build-key",
		"--request-file",
		intent,
		"create-template",
	}, &out); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 1 {
		t.Fatalf("server received %d requests, want 1", hits.Load())
	}
	var got types.Template
	if err := json.Unmarshal(out.Bytes(), &got); err != nil || got.ID != "tpl-built" {
		t.Fatalf("unexpected CLI JSON output %q (%v)", out.String(), err)
	}
}

func TestRequestFileRejectedForUnsupportedCommands(t *testing.T) {
	dir := t.TempDir()
	for _, command := range []string{"status", "list", "templates", "checkpoints", "get", "exec", "unknown"} {
		t.Run(command, func(t *testing.T) {
			var out bytes.Buffer
			err := runWithOutput([]string{
				"--token-file",
				filepath.Join(dir, "missing-token"),
				"--request-file",
				filepath.Join(dir, "intent.json"),
				command,
			}, &out)
			if err == nil || !strings.Contains(err.Error(), "--request-file") {
				t.Fatalf("expected --request-file rejection before reading credentials, got %v", err)
			}
		})
	}
}

func TestForkCheckpoint(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/v1/checkpoints/source/fork" || r.Header.Get("Idempotency-Key") != "fork-key" || r.Header.Get("X-Tenant-ID") != "tenant" {
			t.Errorf("unexpected checkpoint request %s %s", r.Method, r.URL)
		}
		var request types.ForkRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Count != 2 {
			t.Errorf("unexpected fork request %+v, %v", request, err)
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(types.ForkDelivery{
			Sandboxes: []types.Sandbox{
				{
					ID: "sb-1",
				},
				{
					ID: "sb-2",
				},
			},
		})
	}))
	defer server.Close()
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	intent := filepath.Join(dir, "intent.json")
	if err := os.WriteFile(token, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(intent, []byte(`{"count":2}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runWithOutput([]string{
		"--endpoint",
		server.URL,
		"--token-file",
		token,
		"--tenant",
		"tenant",
		"--key",
		"fork-key",
		"--request-file",
		intent,
		"fork-checkpoint",
		"source",
	}, &out); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 1 {
		t.Fatalf("server received %d requests, want 1", hits.Load())
	}
	var got types.ForkDelivery
	if err := json.Unmarshal(out.Bytes(), &got); err != nil || len(got.Sandboxes) != 2 {
		t.Fatalf("unexpected CLI JSON output %q (%v)", out.String(), err)
	}
}

func TestCheckpointCommandWithAndWithoutRequestFile(t *testing.T) {
	expiresAt := time.Date(2026, 12, 8, 4, 0, 0, 0, time.UTC)
	var seen []types.CreateCheckpointRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/sandboxes/sb-1/checkpoint" {
			t.Errorf("unexpected checkpoint request %s %s", r.Method, r.URL)
		}
		var request types.CreateCheckpointRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode checkpoint request: %v", err)
		}
		seen = append(seen, request)
		w.WriteHeader(http.StatusCreated)
		resp := types.Checkpoint{
			ID: "ckpt-1",
		}
		if request.TTLSeconds > 0 {
			resp.ExpiresAt = &expiresAt
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	intent := filepath.Join(dir, "checkpoint.json")
	if err := os.WriteFile(token, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(intent, []byte(`{"ttl_seconds":3600}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var out1 bytes.Buffer
	if err := runWithOutput([]string{"--endpoint", server.URL, "--token-file", token, "checkpoint", "sb-1"}, &out1); err != nil {
		t.Fatal(err)
	}
	var got1 types.Checkpoint
	if err := json.Unmarshal(out1.Bytes(), &got1); err != nil || got1.ID != "ckpt-1" || got1.ExpiresAt != nil {
		t.Fatalf("unexpected permanent checkpoint output %q (%v)", out1.String(), err)
	}

	var out2 bytes.Buffer
	if err := runWithOutput([]string{
		"--endpoint",
		server.URL,
		"--token-file",
		token,
		"--request-file",
		intent,
		"checkpoint",
		"sb-1",
	}, &out2); err != nil {
		t.Fatal(err)
	}
	var got2 types.Checkpoint
	if err := json.Unmarshal(out2.Bytes(), &got2); err != nil || got2.ExpiresAt == nil || !got2.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("unexpected timed checkpoint output %q (%v)", out2.String(), err)
	}
	if len(seen) != 2 || seen[0].TTLSeconds != 0 || seen[1].TTLSeconds != 3600 {
		t.Fatalf("unexpected received checkpoint commands: %+v", seen)
	}
}

func TestAdminQuarantineCommands(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "management.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = ln.Close()
	}()

	var received []types.ManagementRequest
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/manage" || r.Method != http.MethodPost {
				t.Errorf("unexpected management request %s %s", r.Method, r.URL)
			}
			var req types.ManagementRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode management request: %v", err)
			}
			received = append(received, req)
			_ = json.NewEncoder(w).Encode(types.ManagementResponse{
				Quarantine: &types.QuarantineReport{
					Op: req.Quarantine.Op,
				},
			})
		}),
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	defer func() {
		_ = srv.Close()
	}()

	cases := []struct {
		args []string
		want types.QuarantineOptions
	}{
		{
			args: []string{"admin", "--socket", sock, "quarantine", "list"},
			want: types.QuarantineOptions{
				Op: types.QuarantineOpList,
			},
		},
		{
			args: []string{
				"admin",
				"--socket",
				sock,
				"quarantine",
				"inspect",
				"--kind",
				"sandbox",
				"--id",
				"sb-1",
			},
			want: types.QuarantineOptions{
				Op:   types.QuarantineOpInspect,
				Kind: types.QuarantineKindSandbox,
				ID:   "sb-1",
			},
		},
		{
			args: []string{
				"admin",
				"--socket",
				sock,
				"quarantine",
				"purge",
				"vm",
				"vm-9",
				"--force",
			},
			want: types.QuarantineOptions{
				Op:    types.QuarantineOpPurge,
				Kind:  types.QuarantineKindVM,
				ID:    "vm-9",
				Force: true,
			},
		},
	}

	for i, tc := range cases {
		var out bytes.Buffer
		if err := runWithOutput(tc.args, &out); err != nil {
			t.Fatalf("case %d (%v) failed: %v", i, tc.args, err)
		}
		if len(received) != i+1 || received[i].Action != types.ManagementActionQuarantine || received[i].Quarantine == nil || *received[i].Quarantine != tc.want {
			t.Fatalf("case %d sent %+v, want %+v", i, received[i], tc.want)
		}
	}

	for _, bad := range [][]string{
		{"admin", "--socket", sock, "quarantine"},
		{"admin", "--socket", sock, "quarantine", "list", "--force"},
		{"admin", "--socket", sock, "quarantine", "inspect", "vm", "vm-1", "--force"},
		{"admin", "--socket", sock, "quarantine", "purge", "--kind", "vm", "vm", "vm-1"},
		{"admin", "--socket", sock, "quarantine", "purge", "vm", "vm-1", "--dry-run"},
		{"admin", "--socket", sock, "import", "--dry-run", "--oci-layout", "/tmp/oci", "--digest", "sha256:abc"},
		{"admin", "--socket", sock, "gc", "--force"},
		{"admin", "--socket", sock, "status", "--dry-run"},
		{"admin", "--socket", sock, "request", "--dry-run", "--request-file", "/tmp/req.json"},
	} {
		var out bytes.Buffer
		before := len(received)
		if err := runWithOutput(bad, &out); err == nil {
			t.Fatalf("expected validation error for %v", bad)
		}
		if len(received) != before {
			t.Fatalf("command %v unexpectedly sent management request before validation failed", bad)
		}
	}
}
